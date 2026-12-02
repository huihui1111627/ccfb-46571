// Package engine runs scripted transactions against the lock manager and the
// row store: it wires hierarchy lock acquisition, automatic escalation, wait
// timeouts, deadlock victim abort/rollback, memory-pressure escalation,
// background invariant checking and the serial-equivalence verifier.
package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"lockmgr/internal/lock"
	"lockmgr/internal/store"
)

// Status of a transaction.
type Status int32

const (
	StatusActive    Status = 0
	StatusCommitted Status = 1
	StatusAborted   Status = 2
)

func (s Status) String() string {
	switch s {
	case StatusCommitted:
		return "committed"
	case StatusAborted:
		return "aborted"
	default:
		return "active"
	}
}

// Config tunes an Engine run.
type Config struct {
	Seed                int64
	Profile             string
	Tables              []TableSpec
	RequestTimeout      time.Duration // per lock request (0 => 600ms)
	DetectInterval      time.Duration // deadlock detector tick (0 => 20ms)
	PressureInterval    time.Duration // memory pressure tick (0 => 40ms)
	CheckerInterval     time.Duration // invariant checker tick (0 => 100ms)
	EscalationThreshold int           // row locks per table that trigger escalation (0 => 0 disabled; default 24)
	EscalationTimeout   time.Duration // how long an escalation may wait before abandoning (0 => 300ms)
	MaxMemBytes         int64         // lock-table budget (0 => unlimited)
	MemHighWater        float64       // fraction that triggers pressure escalation (default 0.85)
	DetectDeadlocks     bool
	CheckInvariants     bool
}

// DefaultConfig returns production-ish defaults used by the web server.
func DefaultConfig() Config {
	return Config{
		Seed:                20261203,
		Profile:             "stress",
		Tables:              DefaultTables(),
		RequestTimeout:      600 * time.Millisecond,
		DetectInterval:      20 * time.Millisecond,
		PressureInterval:    40 * time.Millisecond,
		CheckerInterval:     100 * time.Millisecond,
		EscalationThreshold: 24,
		EscalationTimeout:   300 * time.Millisecond,
		MaxMemBytes:         8 * 1024 * 1024,
		MemHighWater:        0.85,
		DetectDeadlocks:     true,
		CheckInvariants:     true,
	}
}

// OpRec is one actually-executed operation recorded for serial verification.
type OpRec struct {
	Kind  StepKind
	Table string
	Row   int
	Value string // write value, or observed read value
}

type undoEntry struct {
	table string
	row   int
	old   string
}

// Txn is one transaction execution state.
type Txn struct {
	ID        int64
	Script    *Script
	status    atomic.Int32
	commitSeq int64
	ops       []OpRec
	undo      []undoEntry
	applyMu   sync.Mutex // serializes write-apply vs abort rollback
	started   time.Time
	ended     time.Time
	stepsDone atomic.Int32
	abortWhy  string
	cycle     *lock.Cycle
}

func (t *Txn) Status() Status { return Status(t.status.Load()) }

// LogEntry is one user-facing event line.
type LogEntry struct {
	Seq   int64     `json:"seq"`
	Time  time.Time `json:"time"`
	Level string    `json:"level"` // info | warn | deadlock | escalation | timeout | error
	Type  string    `json:"type"`
	Txn   int64     `json:"txn"`
	Msg   string    `json:"msg"`
}

// DeadlockRecord documents one detected and resolved deadlock.
type DeadlockRecord struct {
	ID          int64        `json:"id"`
	Time        time.Time    `json:"time"`
	Cycles      []lock.Cycle `json:"cycles"`
	Victim      int64        `json:"victim"`
	VictimLocks int          `json:"victimLocks"`
	Why         string       `json:"why"`
}

// EscalationRecord documents one threshold / memory-pressure escalation.
type EscalationRecord struct {
	ID           int64     `json:"id"`
	Time         time.Time `json:"time"`
	Txn          int64     `json:"txn"`
	Table        string    `json:"table"`
	Reason       string    `json:"reason"` // threshold | memory-pressure
	Target       string    `json:"target"`
	RowsBefore   int       `json:"rowsBefore"`
	RowsReleased int       `json:"rowsReleased"`
	Outcome      string    `json:"outcome"` // granted | abandoned-timeout
	WaitMS       int64     `json:"waitMs"`
}

// TimeoutRecord documents one lock-wait timeout (request abandoned, locks kept).
type TimeoutRecord struct {
	ID     int64     `json:"id"`
	Time   time.Time `json:"time"`
	Txn    int64     `json:"txn"`
	Key    string    `json:"key"`
	Mode   string    `json:"mode"`
	WaitMS int64     `json:"waitMs"`
	Scope  string    `json:"scope"` // request | escalation
}

// Stats is the cumulative run counters.
type Stats struct {
	Started           int64 `json:"started"`
	Committed         int64 `json:"committed"`
	Aborted           int64 `json:"aborted"`
	Deadlocks         int64 `json:"deadlocks"`
	Timeouts          int64 `json:"timeouts"`
	LockTableFull     int64 `json:"lockTableFull"`
	Escalations       int64 `json:"escalations"`
	EscalationAbandon int64 `json:"escalationAbandon"`
	MaxWaitMS         int64 `json:"maxWaitMs"`
	InvariantProblems int64 `json:"invariantProblems"`
}

// TxnView is the UI projection of a transaction.
type TxnView struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	StepsDone  int32  `json:"stepsDone"`
	StepsTotal int    `json:"stepsTotal"`
	LocksHeld  int    `json:"locksHeld"`
	AbortWhy   string `json:"abortWhy,omitempty"`
	DurationMS int64  `json:"durationMs"`
}

// State is the full JSON snapshot consumed by the web page.
type State struct {
	Running     bool                      `json:"running"`
	Config      ConfigView                `json:"config"`
	Stats       Stats                     `json:"stats"`
	MemUsed     int64                     `json:"memUsed"`
	MemMax      int64                     `json:"memMax"`
	Snapshot    lock.Snapshot             `json:"snapshot"`
	Graph       map[int64][]lock.WaitEdge `json:"graph"`
	Cycles      []lock.Cycle              `json:"cycles"`
	Txns        []TxnView                 `json:"txns"`
	Log         []LogEntry                `json:"log"`
	Deadlocks   []DeadlockRecord          `json:"deadlocks"`
	Escalations []EscalationRecord        `json:"escalations"`
	Timeouts    []TimeoutRecord           `json:"timeouts"`
	Problems    []string                  `json:"problems"`
	ServerTime  time.Time                 `json:"serverTime"`
}

// ConfigView is the serializable subset of Config shown in the UI.
type ConfigView struct {
	Seed                int64   `json:"seed"`
	Profile             string  `json:"profile"`
	RequestTimeoutMS    int64   `json:"requestTimeoutMs"`
	EscalationThreshold int     `json:"escalationThreshold"`
	EscalationTimeoutMS int64   `json:"escalationTimeoutMs"`
	MaxMemBytes         int64   `json:"maxMemBytes"`
	MemHighWater        float64 `json:"memHighWater"`
}

// Engine owns the lock manager, store, transactions and background loops.
type Engine struct {
	cfg Config
	lm  *lock.Manager
	st  *store.Store

	mu            sync.Mutex
	txns          map[int64]*Txn
	commitOrder   []int64
	nextTxn       int64
	nextCommitSeq int64
	nextLogSeq    int64
	nextDLID      int64
	nextEscID     int64
	nextTOID      int64
	logs          []LogEntry
	deadlocks     []DeadlockRecord
	escalations   []EscalationRecord
	timeouts      []TimeoutRecord
	problems      []string
	stats         Stats
	initial       map[string][]string
	rpp           map[string]int
	escCool       map[string]time.Time // "txnID:table" -> earliest next threshold-escalation attempt

	rootCtx    context.Context
	cancel     context.CancelFunc
	loopsWg    sync.WaitGroup
	batchWg    sync.WaitGroup
	running    atomic.Bool
	pressureMu sync.Mutex
}

// New builds an engine with the configured schema and lock budget.
func New(cfg Config) *Engine {
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 600 * time.Millisecond
	}
	if cfg.DetectInterval <= 0 {
		cfg.DetectInterval = 20 * time.Millisecond
	}
	if cfg.PressureInterval <= 0 {
		cfg.PressureInterval = 40 * time.Millisecond
	}
	if cfg.CheckerInterval <= 0 {
		cfg.CheckerInterval = 100 * time.Millisecond
	}
	if cfg.EscalationThreshold == 0 {
		cfg.EscalationThreshold = 24
	}
	if cfg.EscalationTimeout <= 0 {
		cfg.EscalationTimeout = 300 * time.Millisecond
	}
	if cfg.MemHighWater <= 0 || cfg.MemHighWater >= 1 {
		cfg.MemHighWater = 0.85
	}
	if len(cfg.Tables) == 0 {
		cfg.Tables = DefaultTables()
	}

	e := &Engine{
		cfg:     cfg,
		st:      store.New(),
		txns:    make(map[int64]*Txn),
		initial: make(map[string][]string),
		rpp:     make(map[string]int),
		escCool: make(map[string]time.Time),
	}
	e.rootCtx, e.cancel = context.WithCancel(context.Background())
	e.lm = lock.New(lock.Config{MaxMemBytes: cfg.MaxMemBytes})

	for _, ts := range cfg.Tables {
		initial := InitialValues(ts)
		e.initial[ts.Name] = initial
		e.rpp[ts.Name] = ts.RowsPerPage
		e.st.AddTable(ts.Name, ts.RowsPerPage, initial)
		e.ensureResources(ts)
	}
	return e
}

func (e *Engine) ensureResources(ts TableSpec) {
	tk := lock.TableKey(ts.Name)
	e.lm.EnsureResource(tk, lock.LevelTable, ts.Name, "", "")
	pages := (ts.Rows + ts.RowsPerPage - 1) / ts.RowsPerPage
	for p := 0; p < pages; p++ {
		pageLabel := fmt.Sprintf("p%d", p)
		pk := lock.PageKey(ts.Name, pageLabel)
		e.lm.EnsureResource(pk, lock.LevelPage, ts.Name, pageLabel, "")
		end := (p + 1) * ts.RowsPerPage
		if end > ts.Rows {
			end = ts.Rows
		}
		for r := p * ts.RowsPerPage; r < end; r++ {
			rk := lock.RowKey(ts.Name, pageLabel, fmt.Sprintf("%d", r))
			e.lm.EnsureResource(rk, lock.LevelRow, ts.Name, pageLabel, fmt.Sprintf("%d", r))
		}
	}
}

// LockManager exposes the underlying manager (tests / verifier).
func (e *Engine) LockManager() *lock.Manager { return e.lm }

// Store exposes the row store.
func (e *Engine) Store() *store.Store { return e.st }

// Config returns the effective config.
func (e *Engine) Config() Config { return e.cfg }

// Start launches the detector / pressure / checker loops.
func (e *Engine) Start() {
	e.running.Store(true)
	e.loopsWg.Add(3)
	go e.detectLoop()
	go e.pressureLoop()
	go e.checkerLoop()
}

// StopLoops stops background loops (batches should have finished first).
func (e *Engine) StopLoops() {
	e.cancel()
	e.loopsWg.Wait()
	e.running.Store(false)
}

// Shutdown stops loops and releases every remaining lock (web stop/reset).
func (e *Engine) Shutdown() {
	e.cancel()
	e.loopsWg.Wait()
	e.running.Store(false)
	e.mu.Lock()
	active := make([]int64, 0)
	for id, t := range e.txns {
		if t.Status() == StatusActive {
			active = append(active, id)
		}
	}
	e.mu.Unlock()
	for _, id := range active {
		e.abortTxn(id, "shutdown", nil)
	}
	e.lm.ReleaseAll(-1, nil) // no-op safety; manager has no txn -1
}

// RunBatch executes all scripts concurrently and waits for every transaction.
func (e *Engine) RunBatch(ctx context.Context, scripts []*Script) {
	if ctx == nil {
		ctx = e.rootCtx
	}
	e.mu.Lock()
	e.stats.Started += int64(len(scripts))
	e.mu.Unlock()

	for _, sc := range scripts {
		t := &Txn{ID: sc.ID, Script: sc}
		e.mu.Lock()
		e.txns[sc.ID] = t
		e.mu.Unlock()
		e.batchWg.Add(1)
		go e.runTxn(ctx, t)
	}
	e.batchWg.Wait()
}

// WaitBatch waits for the current batch (used by the web wave runner).
func (e *Engine) WaitBatch() { e.batchWg.Wait() }

func (e *Engine) runTxn(ctx context.Context, t *Txn) {
	defer e.batchWg.Done()
	t.started = time.Now()
	for i := range t.Script.Steps {
		if t.Status() != StatusActive {
			return
		}
		step := &t.Script.Steps[i]
		t.stepsDone.Store(int32(i))
		if err := e.execStep(ctx, t, step); err != nil {
			switch {
			case errors.Is(err, lock.ErrTxnAborted):
				// Detector aborted + rolled back; nothing more to do.
				return
			case errors.Is(err, context.Canceled):
				return
			case errors.Is(err, lock.ErrWaitTimeout), errors.Is(err, lock.ErrLockTableFull):
				// Recorded at the lock helper; the transaction keeps its
				// existing locks and continues with the next step.
				continue
			default:
				e.logf("error", "error", t.ID, "step %s failed: %v", step.Kind, err)
				continue
			}
		}
		if t.Status() != StatusActive {
			return
		}
	}
	if t.Status() == StatusActive {
		e.commit(t)
	}
}

func (e *Engine) execStep(ctx context.Context, t *Txn, step *Step) error {
	timeout := e.cfg.RequestTimeout
	if step.Timeout > 0 {
		timeout = step.Timeout
	}
	switch step.Kind {
	case OpRead, OpReadForUpdate:
		mode := lock.ModeS
		scope := "read"
		if step.Kind == OpReadForUpdate {
			mode = lock.ModeU
			scope = "read-for-update"
		}
		if err := e.lockRow(ctx, t, step.Table, step.Row, mode, timeout, scope); err != nil {
			return err
		}
		val := e.st.Get(step.Table, step.Row)
		e.mu.Lock()
		t.ops = append(t.ops, OpRec{Kind: step.Kind, Table: step.Table, Row: step.Row, Value: val})
		e.mu.Unlock()
		return nil

	case OpWrite:
		if err := e.lockRow(ctx, t, step.Table, step.Row, lock.ModeX, timeout, "write"); err != nil {
			return err
		}
		// Apply + undo are atomic w.r.t. a concurrent deadlock abort.
		t.applyMu.Lock()
		if t.Status() != StatusActive {
			t.applyMu.Unlock()
			return lock.ErrTxnAborted
		}
		old := e.st.Set(step.Table, step.Row, step.Value)
		t.undo = append(t.undo, undoEntry{table: step.Table, row: step.Row, old: old})
		t.ops = append(t.ops, OpRec{Kind: OpWrite, Table: step.Table, Row: step.Row, Value: step.Value})
		t.applyMu.Unlock()
		return nil

	case OpLockTable:
		key := lock.TableKey(step.Table)
		if err := e.lockResource(ctx, t.ID, key, step.Mode, timeout, "lock-table"); err != nil {
			return err
		}
		return nil

	case OpLockPage:
		pageLabel := fmt.Sprintf("p%d", step.PageIdx)
		tk := lock.TableKey(step.Table)
		pk := lock.PageKey(step.Table, pageLabel)
		if err := e.lockResource(ctx, t.ID, tk, lock.AncestorMode(step.Mode), timeout, "lock-page-ancestor"); err != nil {
			return err
		}
		if err := e.lockResource(ctx, t.ID, pk, step.Mode, timeout, "lock-page"); err != nil {
			return err
		}
		return nil

	case OpPause:
		e.sleep(ctx, step.Pause)
		return nil

	case OpCommit:
		e.commit(t)
		return nil

	case OpAbort:
		e.abortTxn(t.ID, "script-requested", nil)
		return nil
	}
	return nil
}

func (e *Engine) sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// lockRow acquires the top-down hierarchy (table intent -> page intent ->
// row mode) and then checks the escalation threshold.
func (e *Engine) lockRow(ctx context.Context, t *Txn, table string, row int, mode lock.Mode, timeout time.Duration, scope string) error {
	spec := e.tableSpec(table)
	rpp := e.cfg.Tables[0].RowsPerPage
	if spec != nil {
		rpp = spec.RowsPerPage
	}
	pageIdx := row / rpp
	pageLabel := fmt.Sprintf("p%d", pageIdx)
	tk := lock.TableKey(table)
	pk := lock.PageKey(table, pageLabel)
	rk := lock.RowKey(table, pageLabel, fmt.Sprintf("%d", row))

	if err := e.lockResource(ctx, t.ID, tk, lock.AncestorMode(mode), timeout, scope+":table-intent"); err != nil {
		return err
	}
	if err := e.lockResource(ctx, t.ID, pk, lock.AncestorMode(mode), timeout, scope+":page-intent"); err != nil {
		return err
	}
	if err := e.lockResource(ctx, t.ID, rk, mode, timeout, scope); err != nil {
		return err
	}
	if e.cfg.EscalationThreshold > 0 {
		e.maybeEscalate(t.ID, tk, "threshold")
	}
	return nil
}

func (e *Engine) tableSpec(name string) *TableSpec {
	for i := range e.cfg.Tables {
		if e.cfg.Tables[i].Name == name {
			return &e.cfg.Tables[i]
		}
	}
	return nil
}

// lockResource wraps manager Acquire with stats / timeout records / memory
// back-pressure retry.
func (e *Engine) lockResource(ctx context.Context, txn int64, key string, mode lock.Mode, timeout time.Duration, scope string) error {
	start := time.Now()
	err := e.lm.Acquire(ctx, txn, key, mode, timeout)
	waitMS := time.Since(start).Milliseconds()
	if err == nil {
		e.mu.Lock()
		if waitMS > e.stats.MaxWaitMS {
			e.stats.MaxWaitMS = waitMS
		}
		e.mu.Unlock()
		return nil
	}
	if errors.Is(err, lock.ErrLockTableFull) {
		e.mu.Lock()
		e.stats.LockTableFull++
		e.mu.Unlock()
		e.logf("warn", "lock_table_full", txn, "锁表内存达上限,优先升级占用最多的事务后重试: %s %s", key, mode)
		e.pressureEscalateTop()
		start = time.Now()
		err = e.lm.Acquire(ctx, txn, key, mode, timeout)
		waitMS = time.Since(start).Milliseconds()
		if err == nil {
			e.mu.Lock()
			if waitMS > e.stats.MaxWaitMS {
				e.stats.MaxWaitMS = waitMS
			}
			e.mu.Unlock()
			return nil
		}
	}
	if errors.Is(err, lock.ErrWaitTimeout) {
		e.recordTimeout(txn, key, mode, waitMS, "request")
	}
	return err
}

func (e *Engine) recordTimeout(txn int64, key string, mode lock.Mode, waitMS int64, scope string) {
	e.mu.Lock()
	e.nextTOID++
	rec := TimeoutRecord{
		ID: e.nextTOID, Time: time.Now(), Txn: txn, Key: key,
		Mode: mode.String(), WaitMS: waitMS, Scope: scope,
	}
	e.timeouts = appendCap(e.timeouts, rec, 500)
	e.stats.Timeouts++
	e.mu.Unlock()
	e.logf("timeout", "timeout", txn, "等锁超时(%s @ %s, 等待%dms): 放弃本次请求,已持有的锁保持不变", mode, key, waitMS)
}

// commit finalizes a transaction: mark committed, record serial position,
// release all locks (undo log discarded).
func (e *Engine) commit(t *Txn) {
	t.applyMu.Lock()
	if !t.status.CompareAndSwap(int32(StatusActive), int32(StatusCommitted)) {
		t.applyMu.Unlock()
		return
	}
	t.ended = time.Now()
	e.mu.Lock()
	t.commitSeq = e.nextCommitSeq
	e.nextCommitSeq++
	e.commitOrder = append(e.commitOrder, t.ID)
	e.stats.Committed++
	dur := t.ended.Sub(t.started).Milliseconds()
	e.mu.Unlock()
	t.applyMu.Unlock()

	e.lm.ReleaseAll(t.ID, nil)
	e.logf("info", "commit", t.ID, "事务提交, 耗时%dms, 释放全部锁", dur)
}

// abortTxn rolls back writes (before-images), releases locks and wakes the
// victim's blocked request. Returns true if this call performed the abort.
func (e *Engine) abortTxn(txnID int64, reason string, cycle *lock.Cycle) bool {
	e.mu.Lock()
	t := e.txns[txnID]
	e.mu.Unlock()
	if t == nil {
		return false
	}
	if !t.status.CompareAndSwap(int32(StatusActive), int32(StatusAborted)) {
		return false
	}
	t.abortWhy = reason
	if cycle != nil {
		c := *cycle
		t.cycle = &c
	}

	// Wait for any in-flight write-apply, then restore before-images.
	t.applyMu.Lock()
	for i := len(t.undo) - 1; i >= 0; i-- {
		u := t.undo[i]
		e.st.Restore(u.table, u.row, u.old)
	}
	t.applyMu.Unlock()
	t.ended = time.Now()

	e.lm.ReleaseAll(txnID, lock.ErrTxnAborted)

	e.mu.Lock()
	e.stats.Aborted++
	e.mu.Unlock()
	if reason == "deadlock" {
		e.logf("deadlock", "abort", txnID, "事务被选为死锁受害者回滚(%d条undo), 锁全部释放", len(t.undo))
	} else {
		e.logf("warn", "abort", txnID, "事务中止: %s, 已回滚%d处写入", reason, len(t.undo))
	}
	return true
}

// ---- escalation ----

func (e *Engine) maybeEscalate(txnID int64, tableKey, reason string) {
	key := fmt.Sprintf("%d:%s", txnID, tableKey)
	e.mu.Lock()
	if until, ok := e.escCool[key]; ok && time.Now().Before(until) {
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()
	count := e.lm.RowLockCount(txnID, tableKey)
	if count < e.cfg.EscalationThreshold {
		return
	}
	e.escalate(txnID, tableKey, reason)
}

// escalationCooldown keeps a transaction from re-attempting a conflicting
// escalation on every subsequent row acquisition.
const escalationCooldown = 1200 * time.Millisecond

func (e *Engine) escalate(txnID int64, tableKey, reason string) {
	target := e.lm.EscalationTarget(txnID, tableKey)
	rowsBefore := e.lm.RowLockCount(txnID, tableKey)
	start := time.Now()
	released, err := e.lm.Escalate(context.Background(), txnID, tableKey, target, e.cfg.EscalationTimeout, reason)
	waitMS := time.Since(start).Milliseconds()

	e.mu.Lock()
	e.nextEscID++
	rec := EscalationRecord{
		ID: e.nextEscID, Time: time.Now(), Txn: txnID, Table: tableKey,
		Reason: reason, Target: target.String(), RowsBefore: rowsBefore, WaitMS: waitMS,
	}
	if err != nil {
		rec.Outcome = "abandoned-timeout"
		e.escalations = appendCap(e.escalations, rec, 500)
		e.stats.EscalationAbandon++
		e.escCool[fmt.Sprintf("%d:%s", txnID, tableKey)] = time.Now().Add(escalationCooldown)
		e.mu.Unlock()
		e.logf("escalation", "escalation-abandon", txnID,
			"行锁%d把→申请%s表锁冲突, 等待%dms超时; 放弃升级, 继续持有行锁(冷却%v后再试)", rowsBefore, target, waitMS, escalationCooldown)
		return
	}
	rec.Outcome = "granted"
	rec.RowsReleased = released
	e.escalations = appendCap(e.escalations, rec, 500)
	e.stats.Escalations++
	e.mu.Unlock()
	e.logf("escalation", "escalation-granted", txnID,
		"持有%d把行锁超过阈值, 成功升级为%s表锁并释放%d把行锁(等待%dms)", rowsBefore, target, released, waitMS)
}

// ---- background loops ----

func (e *Engine) detectLoop() {
	defer e.loopsWg.Done()
	tk := time.NewTicker(e.cfg.DetectInterval)
	defer tk.Stop()
	for {
		select {
		case <-e.rootCtx.Done():
			return
		case <-tk.C:
			e.detectOnce()
		}
	}
}

func (e *Engine) detectOnce() {
	cycles := e.lm.FindDeadlocks()
	for i := range cycles {
		c := cycles[i]
		victim := e.pickVictim(c)
		victimLocks := e.lm.LockCount(victim) // capture before abort releases locks
		if e.abortTxn(victim, "deadlock", &c) {
			e.mu.Lock()
			e.nextDLID++
			rec := DeadlockRecord{
				ID: e.nextDLID, Time: time.Now(),
				Cycles: []lock.Cycle{c}, Victim: victim, VictimLocks: victimLocks,
				Why: "wait-for cycle detected by background detector",
			}
			e.deadlocks = appendCap(e.deadlocks, rec, 500)
			e.stats.Deadlocks++
			e.mu.Unlock()
			path := ""
			for j, t := range c.Txns {
				if j > 0 {
					path += " → "
				}
				path += fmt.Sprintf("T%d", t)
			}
			e.logf("deadlock", "deadlock", victim, "检测到死锁环 %s; 选择持锁最少的 T%d 作为受害者中止回滚", path+" → T"+fmt.Sprint(c.Txns[0]), victim)
		}
	}
}

// pickVictim chooses the cycle transaction holding the fewest locks (cheapest
// rollback), breaking ties by lowest id (deterministic).
func (e *Engine) pickVictim(c lock.Cycle) int64 {
	best := c.Txns[0]
	bestLocks := e.lm.LockCount(best)
	for _, t := range c.Txns[1:] {
		n := e.lm.LockCount(t)
		if n < bestLocks || (n == bestLocks && t < best) {
			best, bestLocks = t, n
		}
	}
	return best
}

func (e *Engine) pressureLoop() {
	defer e.loopsWg.Done()
	tk := time.NewTicker(e.cfg.PressureInterval)
	defer tk.Stop()
	for {
		select {
		case <-e.rootCtx.Done():
			return
		case <-tk.C:
			e.pressureOnce()
		}
	}
}

func (e *Engine) pressureOnce() {
	used, max := e.lm.MemUsage()
	if max <= 0 {
		return
	}
	if float64(used) < float64(max)*e.cfg.MemHighWater {
		return
	}
	e.logf("warn", "memory-pressure", 0, "锁表内存使用 %d/%d (%.0f%%) 达到高水位, 优先升级占用最多的事务",
		used, max, 100*float64(used)/float64(max))
	e.pressureEscalateTop()
}

// pressureEscalateTop escalates the biggest lock holder's largest table. A
// try-lock serializes pressure actions across the background loop and the
// hard-cap retry path.
func (e *Engine) pressureEscalateTop() {
	if !e.pressureMu.TryLock() {
		return
	}
	defer e.pressureMu.Unlock()
	holders := e.lm.TopHolders(5)
	for _, h := range holders {
		tk, rows := e.lm.TopTableForTxn(h.Txn)
		if tk == "" || rows == 0 {
			continue
		}
		// Only escalate transactions still alive in the engine.
		e.mu.Lock()
		t := e.txns[h.Txn]
		alive := t != nil && t.Status() == StatusActive
		e.mu.Unlock()
		if !alive {
			continue
		}
		e.escalate(h.Txn, tk, "memory-pressure")
		return
	}
}

func (e *Engine) checkerLoop() {
	defer e.loopsWg.Done()
	tk := time.NewTicker(e.cfg.CheckerInterval)
	defer tk.Stop()
	for {
		select {
		case <-e.rootCtx.Done():
			return
		case <-tk.C:
			problems := e.lm.CheckInvariants()
			if len(problems) > 0 {
				e.mu.Lock()
				e.problems = append(e.problems, problems...)
				e.stats.InvariantProblems += int64(len(problems))
				e.mu.Unlock()
				for _, p := range problems {
					e.logf("error", "invariant", 0, "锁不变量被破坏: %s", p)
				}
			}
		}
	}
}

// ---- event log / state ----

func (e *Engine) logf(level, typ string, txn int64, format string, args ...any) {
	e.mu.Lock()
	e.nextLogSeq++
	entry := LogEntry{
		Seq: e.nextLogSeq, Time: time.Now(), Level: level, Type: typ,
		Txn: txn, Msg: fmt.Sprintf(format, args...),
	}
	e.logs = appendCap(e.logs, entry, 1200)
	e.mu.Unlock()
}

func appendCap[T any](s []T, v T, capN int) []T {
	s = append(s, v)
	if len(s) > capN {
		s = s[len(s)-capN:]
	}
	return s
}

// State builds the JSON snapshot for the web UI.
func (e *Engine) State() State {
	snap := e.lm.Snapshot()
	graph := e.lm.WaitForGraph()
	cycles := e.lm.FindDeadlocks()
	used, max := e.lm.MemUsage()

	e.mu.Lock()
	stats := e.stats
	logs := append([]LogEntry{}, e.logs...)
	dls := append([]DeadlockRecord{}, e.deadlocks...)
	escs := append([]EscalationRecord{}, e.escalations...)
	tos := append([]TimeoutRecord{}, e.timeouts...)
	probs := append([]string{}, e.problems...)
	txns := make([]TxnView, 0, len(e.txns))
	for _, t := range e.txns {
		txns = append(txns, TxnView{
			ID: t.ID, Name: t.Script.Name, Status: t.Status().String(),
			StepsDone: t.stepsDone.Load(), StepsTotal: len(t.Script.Steps),
			LocksHeld: e.lm.LockCount(t.ID), AbortWhy: t.abortWhy,
			DurationMS: func() int64 {
				if !t.started.IsZero() && !t.ended.IsZero() {
					return t.ended.Sub(t.started).Milliseconds()
				}
				if !t.started.IsZero() {
					return time.Since(t.started).Milliseconds()
				}
				return 0
			}(),
		})
	}
	cfgView := ConfigView{
		Seed: e.cfg.Seed, Profile: e.cfg.Profile,
		RequestTimeoutMS:    e.cfg.RequestTimeout.Milliseconds(),
		EscalationThreshold: e.cfg.EscalationThreshold,
		EscalationTimeoutMS: e.cfg.EscalationTimeout.Milliseconds(),
		MaxMemBytes:         e.cfg.MaxMemBytes, MemHighWater: e.cfg.MemHighWater,
	}
	e.mu.Unlock()

	// newest records first for the panels
	reverseRecords(dls)
	reverseRecords(escs)
	reverseRecords(tos)
	// log newest first
	for i, j := 0, len(logs)-1; i < j; i, j = i+1, j-1 {
		logs[i], logs[j] = logs[j], logs[i]
	}
	sortTxnViews(txns)

	return State{
		Running: e.running.Load(), Config: cfgView, Stats: stats,
		MemUsed: used, MemMax: max, Snapshot: snap, Graph: graph, Cycles: cycles,
		Txns: txns, Log: logs, Deadlocks: dls, Escalations: escs, Timeouts: tos,
		Problems: probs, ServerTime: time.Now(),
	}
}

func reverseRecords[T any](s []T) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

func sortTxnViews(t []TxnView) {
	for i := 1; i < len(t); i++ {
		for j := i; j > 0 && t[j].ID < t[j-1].ID; j-- {
			t[j], t[j-1] = t[j-1], t[j]
		}
	}
}

// SnapshotRecords returns the raw record slices for the self-test.
func (e *Engine) SnapshotRecords() ([]DeadlockRecord, []EscalationRecord, []TimeoutRecord, []string, Stats) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]DeadlockRecord{}, e.deadlocks...),
		append([]EscalationRecord{}, e.escalations...),
		append([]TimeoutRecord{}, e.timeouts...),
		append([]string{}, e.problems...), e.stats
}

// CommittedOrder returns commit sequence for verification.
func (e *Engine) CommittedOrder() []int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]int64{}, e.commitOrder...)
}

// TxnOps returns the recorded operations of a transaction.
func (e *Engine) TxnOps(id int64) []OpRec {
	e.mu.Lock()
	defer e.mu.Unlock()
	t := e.txns[id]
	if t == nil {
		return nil
	}
	return append([]OpRec{}, t.ops...)
}

// InitialData returns the deterministic initial rows used to build the store.
func (e *Engine) InitialData() map[string][]string {
	return e.initial
}

// RowsPerPage returns the layout map.
func (e *Engine) RowsPerPage() map[string]int { return e.rpp }
