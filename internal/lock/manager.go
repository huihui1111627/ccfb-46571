package lock

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Sentinel errors returned by Acquire / Escalate.
var (
	// ErrWaitTimeout means the request waited longer than its timeout and was
	// removed from the queue. The transaction's previously held locks are
	// untouched.
	ErrWaitTimeout = errors.New("lock wait timeout: request abandoned, existing locks kept")
	// ErrTxnAborted means the transaction was chosen as a deadlock victim and
	// all of its locks were released.
	ErrTxnAborted = errors.New("transaction aborted as deadlock victim")
	// ErrLockTableFull means the lock-table memory budget is exhausted and the
	// request could not even be queued.
	ErrLockTableFull = errors.New("lock table memory limit reached")
	// ErrRequestCanceled means a queued request was canceled because its
	// transaction ended (commit / shutdown).
	ErrRequestCanceled = errors.New("lock request canceled")
)

// EventType classifies lock-manager events.
type EventType string

const (
	EvGranted    EventType = "granted"
	EvWaiting    EventType = "waiting"
	EvUpgraded   EventType = "upgraded"
	EvReleased   EventType = "released"
	EvTimeout    EventType = "timeout"
	EvCanceled   EventType = "canceled"
	EvEscalation EventType = "escalation"
	EvFull       EventType = "lock_table_full"
)

// EscInfo describes an automatic escalation carried by a wait node.
type EscInfo struct {
	TableKey     string
	Reason       string // "threshold" | "memory-pressure"
	Target       Mode
	RowsReleased int
}

// Event is one lock-table occurrence. Events are delivered to the Sink
// outside the manager mutex.
type Event struct {
	Seq     uint64
	Time    time.Time
	Type    EventType
	Txn     int64
	Key     string
	Level   Level
	Mode    Mode
	OldMode Mode
	WaitMS  int64
	Esc     *EscInfo
	Msg     string
}

// Config tunes the manager.
type Config struct {
	// MaxMemBytes is the hard lock-table memory budget. 0 = unlimited.
	MaxMemBytes int64
	// Estimated footprint of one granted lock entry / queued request / resource.
	LockBytes     int64
	WaitBytes     int64
	ResourceBytes int64
	// Sink receives events (must be fast / non-blocking).
	Sink func(Event)
}

// Default byte estimates used for the memory budget. They are conservative
// per-entry weights (struct + map overhead).
const (
	DefaultLockBytes     int64 = 224
	DefaultWaitBytes     int64 = 256
	DefaultResourceBytes int64 = 160
)

func (c *Config) withDefaults() Config {
	if c.LockBytes <= 0 {
		c.LockBytes = DefaultLockBytes
	}
	if c.WaitBytes <= 0 {
		c.WaitBytes = DefaultWaitBytes
	}
	if c.ResourceBytes <= 0 {
		c.ResourceBytes = DefaultResourceBytes
	}
	return *c
}

// Lock is one granted lock of one transaction on one resource. A transaction
// has at most one Lock per resource; stronger requests merge/upgrade it.
type Lock struct {
	Txn       int64
	Mode      Mode
	Since     time.Time
	LastGrant time.Time
	Upgrades  int
}

// WaitNode is one queued lock request.
type WaitNode struct {
	ID        uint64
	Txn       int64
	Key       string
	Mode      Mode // requested mode (pre-merge)
	Enqueued  time.Time
	Done      chan struct{}
	granted   bool
	canceled  bool
	err       error
	effMode   Mode
	GrantedAt time.Time
	Esc       *EscInfo
}

// Resource is a table / page / row node in the hierarchy.
type Resource struct {
	Key      string
	Level    Level
	TableKey string
	Table    string
	Page     string
	Row      string
	Grants   map[int64]*Lock
	Queue    []*WaitNode
}

// Manager is the central lock table. All state is guarded by mu; waiters block
// on per-node channels and are woken by the scheduler.
type Manager struct {
	cfg     Config
	mu      sync.Mutex
	res     map[string]*Resource
	nextID  uint64
	nextSeq uint64
	pending []Event
}

// New creates a lock manager.
func New(cfg Config) *Manager {
	cfg = cfg.withDefaults()
	return &Manager{cfg: cfg, res: make(map[string]*Resource)}
}

// EnsureResource pre-registers a hierarchy node so the UI can show the full
// table/page/row tree even before any lock exists.
func (m *Manager) EnsureResource(key string, level Level, table, page, row string) *Resource {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ensureLocked(key, level, table, page, row)
}

func (m *Manager) ensureLocked(key string, level Level, table, page, row string) *Resource {
	r, ok := m.res[key]
	if !ok {
		tk := TableKey(table)
		if level == LevelTable {
			tk = key
		} else if level == LevelPage {
			tk = TableKey(table)
		} else {
			tk = TableKey(table)
		}
		r = &Resource{
			Key: key, Level: level, TableKey: tk,
			Table: table, Page: page, Row: row,
			Grants: make(map[int64]*Lock),
		}
		m.res[key] = r
	}
	return r
}

func (m *Manager) resourceLocked(key string) *Resource {
	r, ok := m.res[key]
	if !ok {
		level, table, page, row, err := ParseKey(key)
		if err != nil {
			// Fallback: treat as table-like opaque resource.
			return m.ensureLocked(key, LevelTable, key, "", "")
		}
		return m.ensureLocked(key, level, table, page, row)
	}
	return r
}

// MemUsage returns estimated lock-table memory and the configured limit.
func (m *Manager) MemUsage() (used, limit int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.memUsedLocked(), m.cfg.MaxMemBytes
}

func (m *Manager) memUsedLocked() int64 {
	var used int64
	used += int64(len(m.res)) * m.cfg.ResourceBytes
	for _, r := range m.res {
		used += int64(len(r.Grants)) * m.cfg.LockBytes
		used += int64(len(r.Queue)) * m.cfg.WaitBytes
	}
	return used
}

// Acquire requests mode on key for txn, waiting at most timeout (0 = wait
// forever) and honoring ctx. Returns ErrWaitTimeout / ErrTxnAborted /
// ErrLockTableFull. On timeout only this request is removed; the transaction's
// other locks remain.
func (m *Manager) Acquire(ctx context.Context, txn int64, key string, mode Mode, timeout time.Duration) error {
	_, err := m.acquire(ctx, txn, key, mode, timeout, nil)
	return err
}

// Escalate enqueues an escalation request on a table resource. When it is
// granted the manager atomically upgrades the table lock and releases all of
// the transaction's row locks on that table. It returns the number of row
// locks released. On timeout the escalation is abandoned and row locks are
// kept.
func (m *Manager) Escalate(ctx context.Context, txn int64, tableKey string, target Mode, timeout time.Duration, reason string) (int, error) {
	n, err := m.acquire(ctx, txn, tableKey, target, timeout, &EscInfo{
		TableKey: tableKey, Reason: reason, Target: target,
	})
	if err != nil {
		return 0, err
	}
	if n.Esc != nil {
		return n.Esc.RowsReleased, nil
	}
	return 0, nil
}

func (m *Manager) acquire(ctx context.Context, txn int64, key string, mode Mode, timeout time.Duration, esc *EscInfo) (*WaitNode, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	r := m.resourceLocked(key)

	// Fast path for a RE-ENTRANT request from a transaction that already holds
	// a lock on this resource (e.g. the per-row table/page intent re-acquire,
	// or a compatible upgrade). The effective mode is merged with the owner's
	// current mode; if it is compatible with every OTHER holder we apply it
	// immediately without entering the FIFO queue. This avoids convoy stalls
	// where a holder's harmless re-acquire queues behind an unrelated blocked
	// head. Brand-new requests (no existing grant) always queue, so the FIFO
	// no-overtake / anti-starvation guarantee for external arrivals is intact.
	if esc == nil {
		if own, ok := r.Grants[txn]; ok {
			eff := Merge(own.Mode, mode)
			compatible := true
			for tid, lk := range r.Grants {
				if tid == txn {
					continue
				}
				if !Compatible(lk.Mode, eff) {
					compatible = false
					break
				}
			}
			if compatible {
				now := time.Now()
				old := own.Mode
				own.Mode = eff
				own.LastGrant = now
				if eff != old {
					own.Upgrades++
					m.emitLocked(Event{
						Type: EvUpgraded, Txn: txn, Key: key, Mode: eff, OldMode: old,
						Msg: fmt.Sprintf("re-entrant upgrade %s -> %s (fast grant)", old, eff),
					})
				}
				evs := m.drainPendingLocked()
				m.mu.Unlock()
				m.flush(evs)
				return nil, nil
			}
		}
	}

	// Hard memory budget backstop (only for requests that actually queue and
	// may add a grant entry).
	if m.cfg.MaxMemBytes > 0 {
		need := m.cfg.WaitBytes + m.cfg.LockBytes
		if m.memUsedLocked()+need > m.cfg.MaxMemBytes {
			m.emitLocked(Event{Type: EvFull, Txn: txn, Key: key, Mode: mode, Msg: "lock table memory budget exceeded"})
			evs := m.drainPendingLocked()
			m.mu.Unlock()
			m.flush(evs)
			return nil, ErrLockTableFull
		}
	}

	n := &WaitNode{
		ID:       m.nextID + 1,
		Txn:      txn,
		Key:      key,
		Mode:     mode,
		Enqueued: time.Now(),
		Done:     make(chan struct{}),
		Esc:      esc,
	}
	m.nextID++
	r.Queue = append(r.Queue, n)
	m.emitLocked(Event{Type: EvWaiting, Txn: txn, Key: key, Mode: mode})
	m.scheduleLocked()

	if n.granted {
		evs := m.drainPendingLocked()
		m.mu.Unlock()
		m.flush(evs)
		return n, nil
	}

	m.mu.Unlock()

	var timerC <-chan time.Time
	var timer *time.Timer
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		timerC = timer.C
		defer timer.Stop()
	}

	select {
	case <-n.Done:
		if n.canceled {
			return n, n.err
		}
		return n, nil
	case <-timerC:
		return m.onTimeout(n), ErrWaitTimeout
	case <-ctx.Done():
		return m.onCancel(n, ctx.Err()), ctx.Err()
	}
}

// onTimeout removes a still-queued node after its deadline. If the node was
// granted concurrently, the grant wins.
func (m *Manager) onTimeout(n *WaitNode) *WaitNode {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n.granted {
		return n
	}
	m.removeNodeLocked(n)
	n.canceled = true
	n.err = ErrWaitTimeout
	m.emitLocked(Event{
		Type: EvTimeout, Txn: n.Txn, Key: n.Key, Mode: n.Mode,
		WaitMS: time.Since(n.Enqueued).Milliseconds(),
		Msg:    "wait timeout; request dropped, held locks kept",
	})
	m.scheduleLocked()
	evs := m.drainPendingLocked()
	m.flush(evs)
	return n
}

func (m *Manager) onCancel(n *WaitNode, cause error) *WaitNode {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n.granted {
		return n
	}
	m.removeNodeLocked(n)
	n.canceled = true
	n.err = cause
	m.emitLocked(Event{Type: EvCanceled, Txn: n.Txn, Key: n.Key, Mode: n.Mode, Msg: "request canceled"})
	m.scheduleLocked()
	evs := m.drainPendingLocked()
	m.flush(evs)
	return n
}

func (m *Manager) removeNodeLocked(target *WaitNode) {
	r := m.res[target.Key]
	if r == nil {
		return
	}
	kept := r.Queue[:0]
	for _, n := range r.Queue {
		if n != target {
			kept = append(kept, n)
		}
	}
	r.Queue = kept
}

// Release releases one lock of txn on key.
func (m *Manager) Release(txn int64, key string) {
	m.mu.Lock()
	r := m.res[key]
	if r != nil {
		if lk, ok := r.Grants[txn]; ok {
			delete(r.Grants, txn)
			m.emitLocked(Event{Type: EvReleased, Txn: txn, Key: key, Mode: lk.Mode})
		}
	}
	m.scheduleLocked()
	evs := m.drainPendingLocked()
	m.mu.Unlock()
	m.flush(evs)
}

// ReleaseAll releases every granted lock of txn and cancels all of its queued
// requests. cause is delivered to blocked Acquire callers (use ErrTxnAborted
// for a deadlock victim).
func (m *Manager) ReleaseAll(txn int64, cause error) {
	if cause == nil {
		cause = ErrRequestCanceled
	}
	m.mu.Lock()
	for _, r := range m.res {
		if lk, ok := r.Grants[txn]; ok {
			delete(r.Grants, txn)
			m.emitLocked(Event{Type: EvReleased, Txn: txn, Key: r.Key, Mode: lk.Mode})
		}
		kept := make([]*WaitNode, 0, len(r.Queue))
		for _, n := range r.Queue {
			if n.Txn == txn && !n.granted {
				n.canceled = true
				n.err = cause
				select {
				case <-n.Done:
				default:
					close(n.Done)
				}
				m.emitLocked(Event{Type: EvCanceled, Txn: txn, Key: r.Key, Mode: n.Mode, Msg: "transaction ended"})
			} else {
				kept = append(kept, n)
			}
		}
		r.Queue = kept
	}
	m.scheduleLocked()
	evs := m.drainPendingLocked()
	m.mu.Unlock()
	m.flush(evs)
}

// scheduleLocked runs the FIFO scheduler over every resource until a full
// pass grants nothing. Escalation grants remove row locks, which in turn can
// unblock row queues, hence the fixed-point loop.
func (m *Manager) scheduleLocked() {
	for {
		progress := false
		// Deterministic resource order keeps event sequences stable.
		keys := make([]string, 0, len(m.res))
		for k := range m.res {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if m.drainQueueLocked(m.res[k]) {
				progress = true
			}
		}
		if !progress {
			return
		}
	}
}

// drainQueueLocked scans a resource queue in strict FIFO order. It grants the
// longest compatible prefix under the CURRENT grant set (newly granted nodes
// are visible to later checks in the same pass), then stops at the first
// request that cannot be granted. Stopping (rather than skipping) is what
// prevents later readers from overtaking a blocked writer: a later request is
// never granted before an earlier conflicting waiter.
func (m *Manager) drainQueueLocked(r *Resource) bool {
	grantedAny := false
	remaining := make([]*WaitNode, 0, len(r.Queue))
	for i, n := range r.Queue {
		if n.canceled {
			continue
		}
		eff, ok := m.canGrantLocked(r, n)
		if !ok {
			remaining = append(remaining, r.Queue[i:]...)
			break
		}
		m.grantLocked(r, n, eff)
		grantedAny = true
	}
	r.Queue = remaining
	return grantedAny
}

// canGrantLocked checks the request against all holders except the requesting
// transaction itself (an upgrade replaces its own old mode).
func (m *Manager) canGrantLocked(r *Resource, n *WaitNode) (Mode, bool) {
	eff := n.Mode
	if own, ok := r.Grants[n.Txn]; ok {
		eff = Merge(own.Mode, n.Mode)
	}
	for tid, lk := range r.Grants {
		if tid == n.Txn {
			continue
		}
		if !Compatible(lk.Mode, eff) {
			return eff, false
		}
	}
	return eff, true
}

func (m *Manager) grantLocked(r *Resource, n *WaitNode, eff Mode) {
	now := time.Now()
	if lk, ok := r.Grants[n.Txn]; ok {
		old := lk.Mode
		lk.Mode = eff
		lk.LastGrant = now
		if eff != old {
			lk.Upgrades++
			m.emitLocked(Event{
				Type: EvUpgraded, Txn: n.Txn, Key: r.Key,
				Mode: eff, OldMode: old, WaitMS: now.Sub(n.Enqueued).Milliseconds(),
				Msg: fmt.Sprintf("lock upgraded %s -> %s", old, eff),
			})
		}
	} else {
		r.Grants[n.Txn] = &Lock{
			Txn: n.Txn, Mode: eff, Since: now, LastGrant: now,
		}
		m.emitLocked(Event{
			Type: EvGranted, Txn: n.Txn, Key: r.Key, Mode: eff,
			WaitMS: now.Sub(n.Enqueued).Milliseconds(),
		})
	}
	n.granted = true
	n.effMode = eff
	n.GrantedAt = now
	select {
	case <-n.Done:
	default:
		close(n.Done)
	}

	if n.Esc != nil {
		rows := m.releaseTableRowsLocked(n.Txn, n.Esc.TableKey)
		n.Esc.RowsReleased = rows
		esc := *n.Esc
		esc.Target = eff
		esc.RowsReleased = rows
		m.emitLocked(Event{
			Type: EvEscalation, Txn: n.Txn, Key: n.Esc.TableKey, Mode: eff,
			Esc:    &esc,
			WaitMS: now.Sub(n.Enqueued).Milliseconds(),
			Msg:    fmt.Sprintf("escalated to %s on %s; released %d row locks", eff, n.Esc.TableKey, rows),
		})
	}
}

// releaseTableRowsLocked removes all row-level grants of txn under tableKey.
// Called while the escalation table lock has just been granted, so the table
// lock now covers those rows.
func (m *Manager) releaseTableRowsLocked(txn int64, tableKey string) int {
	released := 0
	for _, r := range m.res {
		if r.Level != LevelRow || r.TableKey != tableKey {
			continue
		}
		if lk, ok := r.Grants[txn]; ok {
			delete(r.Grants, txn)
			released++
			m.emitLocked(Event{Type: EvReleased, Txn: txn, Key: r.Key, Mode: lk.Mode, Msg: "released by table escalation"})
		}
	}
	return released
}

// RowLockCount returns the number of row locks txn currently holds on tableKey.
func (m *Manager) RowLockCount(txn int64, tableKey string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, r := range m.res {
		if r.Level == LevelRow && r.TableKey == tableKey {
			if _, ok := r.Grants[txn]; ok {
				n++
			}
		}
	}
	return n
}

// EscalationTarget decides the mode an escalation must take: X when the
// transaction holds any X/U row lock on the table (or a stronger ancestor),
// otherwise S.
func (m *Manager) EscalationTarget(txn int64, tableKey string) Mode {
	m.mu.Lock()
	defer m.mu.Unlock()
	target := ModeS
	for _, r := range m.res {
		if r.Level != LevelRow || r.TableKey != tableKey {
			continue
		}
		if lk, ok := r.Grants[txn]; ok {
			switch lk.Mode {
			case ModeX, ModeU:
				return ModeX
			case ModeSIX:
				target = ModeX
			}
		}
	}
	// If the txn already holds a strong table/page lock, reflect that.
	if tr := m.res[tableKey]; tr != nil {
		if lk, ok := tr.Grants[txn]; ok {
			if lk.Mode == ModeX {
				return ModeX
			}
			if lk.Mode == ModeSIX {
				return ModeX
			}
			if lk.Mode == ModeU {
				return ModeX
			}
		}
	}
	return target
}

// HolderFootprint summarizes one transaction's lock-table occupation.
type HolderFootprint struct {
	Txn       int64
	Locks     int
	WaitNodes int
	Bytes     int64
}

// TopHolders returns transactions with the most granted lock entries,
// descending. Used by memory-pressure escalation.
func (m *Manager) TopHolders(n int) []HolderFootprint {
	m.mu.Lock()
	defer m.mu.Unlock()
	acc := make(map[int64]*HolderFootprint)
	for _, r := range m.res {
		for tid, lk := range r.Grants {
			h := acc[tid]
			if h == nil {
				h = &HolderFootprint{Txn: tid}
				acc[tid] = h
			}
			h.Locks++
			h.Bytes += m.cfg.LockBytes
			_ = lk
		}
		for _, n := range r.Queue {
			h := acc[n.Txn]
			if h == nil {
				h = &HolderFootprint{Txn: n.Txn}
				acc[n.Txn] = h
			}
			h.WaitNodes++
			h.Bytes += m.cfg.WaitBytes
		}
	}
	out := make([]HolderFootprint, 0, len(acc))
	for _, h := range acc {
		out = append(out, *h)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Locks != out[j].Locks {
			return out[i].Locks > out[j].Locks
		}
		return out[i].Txn < out[j].Txn
	})
	if n > 0 && len(out) > n {
		out = out[:n]
	}
	return out
}

// TopTableForTxn returns the table on which txn holds the most row locks and
// that count (0 if none).
func (m *Manager) TopTableForTxn(txn int64) (tableKey string, rows int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	counts := make(map[string]int)
	for _, r := range m.res {
		if r.Level != LevelRow {
			continue
		}
		if _, ok := r.Grants[txn]; ok {
			counts[r.TableKey]++
		}
	}
	for tk, c := range counts {
		if c > rows || (c == rows && tk < tableKey) {
			tableKey, rows = tk, c
		}
	}
	return tableKey, rows
}

// LockCount returns the number of granted entries of txn.
func (m *Manager) LockCount(txn int64) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, r := range m.res {
		if _, ok := r.Grants[txn]; ok {
			n++
		}
	}
	return n
}

// WaitEdge is one edge in the wait-for graph: waiting txn From waits for
// holder/waiter To because of Key.
type WaitEdge struct {
	From     int64  `json:"from"`
	To       int64  `json:"to"`
	Key      string `json:"key"`
	Level    Level  `json:"level"`
	Reason   string `json:"reason"` // "conflict" | "queue"
	ReqMode  Mode   `json:"reqMode"`
	HeldMode Mode   `json:"heldMode"`
}

// Cycle is a detected deadlock ring. Txns[i] waits for Txns[i+1] (wrap).
type Cycle struct {
	Txns  []int64    `json:"txns"`
	Edges []WaitEdge `json:"edges"`
}

// WaitForGraph builds the full current wait-for graph for visualization.
// It contains lock-conflict edges plus strict-FIFO queue-precedence edges
// (a later queued request cannot overtake an earlier one).
func (m *Manager) WaitForGraph() map[int64][]WaitEdge {
	return m.buildGraph(true)
}

// WaitForConflictGraph builds only lock-conflict edges. Deadlock detection
// uses this standard wait-for graph: queue-order dependencies are fairness
// mechanics resolved by the per-request timeout instead of victim abort.
func (m *Manager) WaitForConflictGraph() map[int64][]WaitEdge {
	return m.buildGraph(false)
}

func (m *Manager) buildGraph(includeQueue bool) map[int64][]WaitEdge {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := make(map[int64][]WaitEdge)
	for _, r := range m.res {
		for i, n := range r.Queue {
			if n.granted || n.canceled {
				continue
			}
			eff := n.Mode
			if own, ok := r.Grants[n.Txn]; ok {
				eff = Merge(own.Mode, n.Mode)
			}
			// Conflict edges to current holders.
			for tid, lk := range r.Grants {
				if tid == n.Txn {
					continue
				}
				if !Compatible(lk.Mode, eff) {
					g[n.Txn] = append(g[n.Txn], WaitEdge{
						From: n.Txn, To: tid, Key: r.Key, Level: r.Level,
						Reason: "conflict", ReqMode: eff, HeldMode: lk.Mode,
					})
				}
			}
			if !includeQueue {
				continue
			}
			// Queue-precedence edges to earlier waiters.
			for j := 0; j < i; j++ {
				e := r.Queue[j]
				if e.granted || e.canceled || e.Txn == n.Txn {
					continue
				}
				g[n.Txn] = append(g[n.Txn], WaitEdge{
					From: n.Txn, To: e.Txn, Key: r.Key, Level: r.Level,
					Reason: "queue", ReqMode: eff, HeldMode: e.Mode,
				})
			}
		}
	}
	return g
}

// FindDeadlocks returns one representative cycle per strongly connected
// component of the CONFLICT wait-for graph that contains a cycle. Detection
// is O(V+E) via Tarjan SCC plus a bounded cycle extraction, so dense graphs
// can never trigger exponential simple-cycle enumeration.
func (m *Manager) FindDeadlocks() []Cycle {
	g := m.WaitForConflictGraph()
	adj := make(map[int64][]WaitEdge)
	nodesSet := make(map[int64]bool)
	for from, edges := range g {
		nodesSet[from] = true
		seen := make(map[string]bool)
		for _, e := range edges {
			nodesSet[e.To] = true
			k := fmt.Sprintf("%d->%d@%s:%s", e.From, e.To, e.Key, e.Reason)
			if seen[k] {
				continue
			}
			seen[k] = true
			adj[from] = append(adj[from], e)
		}
		sort.Slice(adj[from], func(i, j int) bool {
			if adj[from][i].To != adj[from][j].To {
				return adj[from][i].To < adj[from][j].To
			}
			return adj[from][i].Key < adj[from][j].Key
		})
	}
	nodes := make([]int64, 0, len(nodesSet))
	for t := range nodesSet {
		nodes = append(nodes, t)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })

	sccs := tarjanSCC(nodes, adj)
	var cycles []Cycle
	for _, comp := range sccs {
		if len(cycles) >= 32 {
			break
		}
		if len(comp) < 2 {
			continue // self-loops are never produced by the graph builder
		}
		compSet := make(map[int64]bool, len(comp))
		for _, t := range comp {
			compSet[t] = true
		}
		if c := extractCycle(adj, comp, compSet); c != nil {
			cycles = append(cycles, *c)
		}
	}
	return cycles
}

// tarjanSCC returns strongly connected components (Tarjan's algorithm).
func tarjanSCC(nodes []int64, adj map[int64][]WaitEdge) [][]int64 {
	index := make(map[int64]int)
	low := make(map[int64]int)
	onStack := make(map[int64]bool)
	var stack []int64
	var sccs [][]int64
	idx := 0

	var connect func(v int64)
	connect = func(v int64) {
		index[v] = idx
		low[v] = idx
		idx++
		stack = append(stack, v)
		onStack[v] = true

		for _, e := range adj[v] {
			w := e.To
			if _, ok := index[w]; !ok {
				connect(w)
				if low[w] < low[v] {
					low[v] = low[w]
				}
			} else if onStack[w] && index[w] < low[v] {
				low[v] = index[w]
			}
		}
		if low[v] == index[v] {
			var comp []int64
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp = append(comp, w)
				if w == v {
					break
				}
			}
			sccs = append(sccs, comp)
		}
	}
	for _, v := range nodes {
		if _, ok := index[v]; !ok {
			connect(v)
		}
	}
	return sccs
}

// extractCycle pulls one simple cycle inside an SCC via bounded DFS with an
// on-path map.
func extractCycle(adj map[int64][]WaitEdge, comp []int64, compSet map[int64]bool) *Cycle {
	start := comp[0]
	for _, t := range comp[1:] {
		if t < start {
			start = t
		}
	}
	path := []int64{start}
	pos := map[int64]int{start: 0}
	var edges []WaitEdge
	steps := 0

	var dfs func(cur int64) *Cycle
	dfs = func(cur int64) *Cycle {
		for _, e := range adj[cur] {
			steps++
			if steps > 20000 {
				return nil
			}
			w := e.To
			if !compSet[w] {
				continue
			}
			if p, ok := pos[w]; ok {
				cycTxns := append([]int64{}, path[p:]...)
				cycEdges := append([]WaitEdge{}, edges[p:]...)
				cycEdges = append(cycEdges, e)
				return &Cycle{Txns: cycTxns, Edges: cycEdges}
			}
			pos[w] = len(path)
			path = append(path, w)
			edges = append(edges, e)
			if c := dfs(w); c != nil {
				return c
			}
			path = path[:len(path)-1]
			delete(pos, w)
			edges = edges[:len(edges)-1]
		}
		return nil
	}
	return dfs(start)
}

// CheckInvariants verifies that no resource has pairwise incompatible grants.
// It is the authoritative safety check run continuously by the engine and by
// the self-test.
func (m *Manager) CheckInvariants() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var problems []string
	for key, r := range m.res {
		locks := make([]*Lock, 0, len(r.Grants))
		for _, lk := range r.Grants {
			locks = append(locks, lk)
		}
		sort.Slice(locks, func(i, j int) bool { return locks[i].Txn < locks[j].Txn })
		for i := 0; i < len(locks); i++ {
			for j := i + 1; j < len(locks); j++ {
				if !Compatible(locks[i].Mode, locks[j].Mode) {
					problems = append(problems, fmt.Sprintf(
						"conflicting grants on %s: txn %d %s vs txn %d %s",
						key, locks[i].Txn, locks[i].Mode, locks[j].Txn, locks[j].Mode))
				}
			}
		}
	}
	return problems
}

// LockInfo / WaitInfo / ResourceSnap / Snapshot are read-only view types.
type LockInfo struct {
	Txn      int64  `json:"txn"`
	Mode     string `json:"mode"`
	ModeCode int    `json:"modeCode"`
	SinceMS  int64  `json:"sinceMs"`
	Upgrades int    `json:"upgrades"`
}

type WaitInfo struct {
	Txn      int64  `json:"txn"`
	Mode     string `json:"mode"`
	ModeCode int    `json:"modeCode"`
	WaitMS   int64  `json:"waitMs"`
	Pos      int    `json:"pos"`
	Esc      bool   `json:"esc"`
	Reason   string `json:"reason"`
}

type ResourceSnap struct {
	Key     string     `json:"key"`
	Level   string     `json:"level"`
	LevelID int        `json:"levelId"`
	Table   string     `json:"table"`
	Page    string     `json:"page"`
	Row     string     `json:"row"`
	Grants  []LockInfo `json:"grants"`
	Waiters []WaitInfo `json:"waiters"`
}

// Snapshot is a consistent copy of the whole lock table for the UI/checker.
type Snapshot struct {
	Resources []ResourceSnap `json:"resources"`
	MemUsed   int64          `json:"memUsed"`
	MemMax    int64          `json:"memMax"`
	LockTotal int            `json:"lockTotal"`
	WaitTotal int            `json:"waitTotal"`
	Time      time.Time      `json:"time"`
}

// Snapshot builds a point-in-time view sorted by resource key.
func (m *Manager) Snapshot() Snapshot {
	m.mu.Lock()
	now := time.Now()
	snap := Snapshot{MemUsed: m.memUsedLocked(), MemMax: m.cfg.MaxMemBytes, Time: now}
	keys := make([]string, 0, len(m.res))
	for k := range m.res {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		r := m.res[k]
		rs := ResourceSnap{
			Key: r.Key, Level: r.Level.String(), LevelID: int(r.Level),
			Table: r.Table, Page: r.Page, Row: r.Row,
			Grants: []LockInfo{}, Waiters: []WaitInfo{},
		}
		for _, lk := range r.Grants {
			rs.Grants = append(rs.Grants, LockInfo{
				Txn: lk.Txn, Mode: lk.Mode.String(), ModeCode: int(lk.Mode),
				SinceMS: now.Sub(lk.Since).Milliseconds(), Upgrades: lk.Upgrades,
			})
			snap.LockTotal++
		}
		sort.Slice(rs.Grants, func(i, j int) bool { return rs.Grants[i].Txn < rs.Grants[j].Txn })
		for i, n := range r.Queue {
			if n.granted || n.canceled {
				continue
			}
			reason := ""
			if n.Esc != nil {
				reason = n.Esc.Reason
			}
			rs.Waiters = append(rs.Waiters, WaitInfo{
				Txn: n.Txn, Mode: n.Mode.String(), ModeCode: int(n.Mode),
				WaitMS: now.Sub(n.Enqueued).Milliseconds(), Pos: i + 1,
				Esc: n.Esc != nil, Reason: reason,
			})
			snap.WaitTotal++
		}
		snap.Resources = append(snap.Resources, rs)
	}
	m.mu.Unlock()
	return snap
}

// Pending event plumbing: events are collected under the mutex and flushed
// after unlock so the sink never runs under the lock.
func (m *Manager) emitLocked(e Event) {
	m.nextSeq++
	e.Seq = m.nextSeq
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	if e.Level == 0 && e.Key != "" {
		if lvl, _, _, _, err := ParseKey(e.Key); err == nil {
			e.Level = lvl
		}
	}
	m.pending = append(m.pending, e)
}

func (m *Manager) drainPendingLocked() []Event {
	if len(m.pending) == 0 {
		return nil
	}
	out := m.pending
	m.pending = nil
	return out
}

func (m *Manager) flush(evs []Event) {
	if m.cfg.Sink == nil || len(evs) == 0 {
		return
	}
	for _, e := range evs {
		func() {
			defer func() { _ = recover() }() // a bad sink must not kill the manager
			m.cfg.Sink(e)
		}()
	}
}
