package engine

import (
	"fmt"
	"math/rand"
	"time"

	"lockmgr/internal/lock"
)

// StepKind enumerates scripted operations.
type StepKind int

const (
	OpRead          StepKind = iota // plain row read            -> S on row (+IS ancestors)
	OpReadForUpdate                 // read intending to write    -> U on row (+IX ancestors)
	OpWrite                         // row write                  -> X on row (+IX ancestors; upgrades S/U)
	OpLockTable                     // explicit table lock        -> given mode on table
	OpLockPage                      // explicit page lock         -> given mode on page (+intent table)
	OpPause                         // think time (concurrency window)
	OpCommit
	OpAbort
)

func (k StepKind) String() string {
	switch k {
	case OpRead:
		return "read"
	case OpReadForUpdate:
		return "read-for-update"
	case OpWrite:
		return "write"
	case OpLockTable:
		return "lock-table"
	case OpLockPage:
		return "lock-page"
	case OpPause:
		return "pause"
	case OpCommit:
		return "commit"
	case OpAbort:
		return "abort"
	default:
		return "?"
	}
}

// Step is one scripted transaction operation.
type Step struct {
	Kind    StepKind
	Table   string
	PageIdx int // for OpLockPage
	Row     int // row index within table for row ops
	Mode    lock.Mode
	Value   string
	Pause   time.Duration
	Timeout time.Duration // 0 -> engine default request timeout
	Label   string
}

// Script is one transaction's generated read/write/lock sequence.
type Script struct {
	ID    int64
	Name  string
	Steps []Step
}

// TableSpec describes a relation and its physical layout.
type TableSpec struct {
	Name        string
	Rows        int
	RowsPerPage int
}

// GenConfig controls the seeded workload generator.
type GenConfig struct {
	Seed       int64
	Txns       int
	StepsMin   int
	StepsMax   int
	Tables     []TableSpec
	HotRows    int     // number of hot rows per table (year-end inventory category)
	HotProb    float64 // probability a row op lands in the hot subset
	PauseMaxMS int
	AbortProb  float64
	// CoarseProb is the per-transaction probability of a leading table-lock
	// step (year-end category-freeze pattern). 0 disables it.
	CoarseProb float64
	Timeout    time.Duration // per-step timeout override baked into some steps? 0 => engine default
	Profile    string
}

// DefaultTables is the consignment-shop schema from the story: bags, watches,
// jewelry and accessories, 240 rows each, 30 rows/page (8 pages/table).
func DefaultTables() []TableSpec {
	return []TableSpec{
		{Name: "bags", Rows: 240, RowsPerPage: 30},
		{Name: "watches", Rows: 240, RowsPerPage: 30},
		{Name: "jewelry", Rows: 240, RowsPerPage: 30},
		{Name: "accessories", Rows: 240, RowsPerPage: 30},
	}
}

// InitialValues builds deterministic initial row values.
func InitialValues(t TableSpec) []string {
	v := make([]string, t.Rows)
	for i := 0; i < t.Rows; i++ {
		v[i] = fmt.Sprintf("init:%s:%04d", t.Name, i)
	}
	return v
}

// GenerateStress produces the fixed-seed large concurrent workload. The same
// seed always yields the same scripts.
func GenerateStress(cfg GenConfig) []*Script {
	if cfg.StepsMin <= 0 {
		cfg.StepsMin = 22
	}
	if cfg.StepsMax < cfg.StepsMin {
		cfg.StepsMax = cfg.StepsMin + 18
	}
	if cfg.HotRows <= 0 || cfg.HotRows > minRows(cfg.Tables) {
		cfg.HotRows = 48
	}
	if cfg.HotProb == 0 {
		cfg.HotProb = 0.82
	}
	if cfg.PauseMaxMS <= 0 {
		cfg.PauseMaxMS = 3
	}
	rng := rand.New(rand.NewSource(cfg.Seed))
	scripts := make([]*Script, 0, cfg.Txns)
	valSeq := 0

	for id := 0; id < cfg.Txns; id++ {
		sc := &Script{ID: int64(id), Name: fmt.Sprintf("txn-%04d", id)}
		// A real transaction works mostly on one relation (one category of
		// goods); concentrating row ops on a home table makes per-table lock
		// counts reach the escalation threshold and keeps wait cycles local.
		home := cfg.Tables[rng.Intn(len(cfg.Tables))]
		n := cfg.StepsMin + rng.Intn(cfg.StepsMax-cfg.StepsMin+1)
		used := 0
		for used < n {
			pick := rng.Float64()
			switch {
			case pick < 0.33: // plain read
				t, row := pickTxnRow(rng, cfg, home)
				sc.Steps = append(sc.Steps, Step{Kind: OpRead, Table: t.Name, Row: row})
				used++
			case pick < 0.53: // read-for-update then write: staggered at read phase (requirement 5)
				t, row := pickTxnRow(rng, cfg, home)
				sc.Steps = append(sc.Steps, Step{Kind: OpReadForUpdate, Table: t.Name, Row: row, Label: "读阶段取U锁错开"})
				sc.Steps = append(sc.Steps, Step{Kind: OpPause, Pause: time.Duration(1+rng.Intn(cfg.PauseMaxMS)) * time.Millisecond})
				valSeq++
				sc.Steps = append(sc.Steps, Step{Kind: OpWrite, Table: t.Name, Row: row, Value: fmt.Sprintf("u%d-%d", cfg.Seed, valSeq)})
				used += 3
			case pick < 0.58: // plain read then upgrade to write: classic deadlock-prone pattern (detector covers)
				t, row := pickTxnRow(rng, cfg, home)
				sc.Steps = append(sc.Steps, Step{Kind: OpRead, Table: t.Name, Row: row})
				sc.Steps = append(sc.Steps, Step{Kind: OpPause, Pause: time.Duration(1+rng.Intn(cfg.PauseMaxMS)) * time.Millisecond})
				valSeq++
				sc.Steps = append(sc.Steps, Step{Kind: OpWrite, Table: t.Name, Row: row, Value: fmt.Sprintf("r%d-%d", cfg.Seed, valSeq)})
				used += 3
			case pick < 0.86: // direct write
				t, row := pickTxnRow(rng, cfg, home)
				valSeq++
				sc.Steps = append(sc.Steps, Step{Kind: OpWrite, Table: t.Name, Row: row, Value: fmt.Sprintf("w%d-%d", cfg.Seed, valSeq)})
				used++
			case pick < 0.94: // explicit page lock
				t := cfg.Tables[rng.Intn(len(cfg.Tables))]
				pages := t.Rows / t.RowsPerPage
				if t.Rows%t.RowsPerPage != 0 {
					pages++
				}
				mode := lock.ModeS
				if rng.Float64() < 0.35 {
					mode = lock.ModeX
				}
				sc.Steps = append(sc.Steps, Step{
					Kind: OpLockPage, Table: t.Name, PageIdx: rng.Intn(pages), Mode: mode,
				})
				used++
			default: // think pause
				sc.Steps = append(sc.Steps, Step{
					Kind: OpPause, Pause: time.Duration(1+rng.Intn(cfg.PauseMaxMS)) * time.Millisecond,
				})
				used++
			}
		}
		// Realistic category-freeze pattern (year-end inventory): a small
		// fraction of transactions open with one clean table lock on their
		// home table BEFORE any row work, so the table request is judged
		// against existing row/page intent locks at table granularity
		// (O(txns), no row scan).
		if cfg.CoarseProb > 0 && rng.Float64() < cfg.CoarseProb {
			mode := lock.ModeS
			if rng.Float64() < 0.15 {
				mode = lock.ModeX
			}
			head := Step{Kind: OpLockTable, Table: home.Name, Mode: mode, Label: "开场表锁(品类盘点统计)"}
			sc.Steps = append([]Step{head}, sc.Steps...)
		}
		if cfg.AbortProb > 0 && rng.Float64() < cfg.AbortProb {
			sc.Steps = append(sc.Steps, Step{Kind: OpAbort, Label: "脚本随机中止"})
		} else {
			sc.Steps = append(sc.Steps, Step{Kind: OpCommit})
		}
		scripts = append(scripts, sc)
	}
	return scripts
}

func pickRow(rng *rand.Rand, cfg GenConfig) (TableSpec, int) {
	t := cfg.Tables[rng.Intn(len(cfg.Tables))]
	if rng.Float64() < cfg.HotProb && cfg.HotRows > 0 && cfg.HotRows <= t.Rows {
		return t, rng.Intn(cfg.HotRows)
	}
	return t, rng.Intn(t.Rows)
}

// pickTxnRow picks a row for a transaction that has a home table: with
// probability homeShare the operation targets the home relation (and its hot
// subset with the configured hot probability); otherwise it is fully random.
func pickTxnRow(rng *rand.Rand, cfg GenConfig, home TableSpec) (TableSpec, int) {
	const homeShare = 0.72
	if rng.Float64() < homeShare {
		t := home
		if cfg.HotRows > 0 && cfg.HotRows <= t.Rows && rng.Float64() < cfg.HotProb {
			return t, rng.Intn(cfg.HotRows)
		}
		return t, rng.Intn(t.Rows)
	}
	return pickRow(rng, cfg)
}

func minRows(ts []TableSpec) int {
	m := 1 << 30
	for _, t := range ts {
		if t.Rows < m {
			m = t.Rows
		}
	}
	return m
}

// DemoDeadlock returns four deterministic two-transaction deadlock pairs on
// disjoint hot rows. The pauses order the acquisitions so the cycle forms
// reliably: A holds S(r0) and waits X(r1); B holds S(r1) and waits X(r0).
func DemoDeadlock(tables []TableSpec) []*Script {
	t := tables[0].Name
	mk := func(id int64, a, b int, side int) *Script {
		s := &Script{ID: id, Name: fmt.Sprintf("deadlock-pair%d-%s", id/2, map[bool]string{true: "A", false: "B"}[side == 0])}
		if side == 0 {
			s.Steps = []Step{
				{Kind: OpRead, Table: t, Row: a, Label: "持有S(rA)"},
				{Kind: OpPause, Pause: 70 * time.Millisecond},
				{Kind: OpWrite, Table: t, Row: b, Value: fmt.Sprintf("dl-%d-A", id), Label: "升级/写rB→等待"},
				{Kind: OpPause, Pause: 30 * time.Millisecond},
				{Kind: OpCommit},
			}
		} else {
			s.Steps = []Step{
				{Kind: OpPause, Pause: 25 * time.Millisecond},
				{Kind: OpRead, Table: t, Row: b, Label: "持有S(rB)"},
				{Kind: OpPause, Pause: 70 * time.Millisecond},
				{Kind: OpWrite, Table: t, Row: a, Value: fmt.Sprintf("dl-%d-B", id), Label: "升级/写rA→等待"},
				{Kind: OpPause, Pause: 30 * time.Millisecond},
				{Kind: OpCommit},
			}
		}
		return s
	}
	var out []*Script
	id := int64(1000)
	for pair := 0; pair < 4; pair++ {
		a := pair * 2
		b := pair*2 + 1
		out = append(out, mk(id, a, b, 0))
		id++
		out = append(out, mk(id, a, b, 1))
		id++
	}
	return out
}

// DemoTimeout returns a holder that keeps an X row lock for a while and a
// waiter whose read request times out but whose transaction survives.
func DemoTimeout(tables []TableSpec, timeout time.Duration) []*Script {
	t := tables[0].Name
	holder := &Script{ID: 2000, Name: "timeout-holder"}
	holder.Steps = []Step{
		{Kind: OpWrite, Table: t, Row: 20, Value: "holder-keeps-lock", Label: "持有X(r20)"},
		{Kind: OpPause, Pause: 1400 * time.Millisecond},
		{Kind: OpCommit},
	}
	waiter := &Script{ID: 2001, Name: "timeout-waiter"}
	waiter.Steps = []Step{
		{Kind: OpPause, Pause: 80 * time.Millisecond},
		{Kind: OpRead, Table: t, Row: 20, Timeout: timeout, Label: "等X(r20),超时只放弃本次请求"},
		{Kind: OpRead, Table: t, Row: 21, Label: "超时后继续,读另一行"},
		{Kind: OpWrite, Table: t, Row: 22, Value: "waiter-continued"},
		{Kind: OpCommit},
	}
	return []*Script{holder, waiter}
}

// DemoEscalationConflict returns a scenario where a reader transaction crosses
// the escalation threshold while another transaction holds an incompatible
// table intent; the escalation waits, times out and is abandoned while the
// row locks stay.
func DemoEscalationConflict(tables []TableSpec, escTimeout time.Duration) []*Script {
	t := tables[0].Name
	holder := &Script{ID: 3000, Name: "table-ix-holder"}
	holder.Steps = []Step{
		{Kind: OpLockTable, Table: t, Mode: lock.ModeIX, Label: "持有表IX(与IS共存,与升级S冲突)"},
		{Kind: OpPause, Pause: 900 * time.Millisecond},
		{Kind: OpCommit},
	}
	big := &Script{ID: 3001, Name: "row-lock-big-escalate-abandon"}
	// 8 plain row reads -> crosses threshold 4; escalation to table S conflicts
	// with the holder's IX, waits escTimeout and is abandoned; then keeps going.
	for i := 0; i < 8; i++ {
		big.Steps = append(big.Steps, Step{Kind: OpRead, Table: t, Row: 40 + i})
	}
	big.Steps = append(big.Steps,
		Step{Kind: OpPause, Pause: 20 * time.Millisecond},
		Step{Kind: OpRead, Table: t, Row: 60, Label: "放弃升级后行锁仍在,继续读"},
		Step{Kind: OpCommit},
	)
	// Give the IX holder a head start.
	big.Steps[0] = Step{Kind: OpPause, Pause: 40 * time.Millisecond}
	return []*Script{holder, big}
}

// DemoEscalationOK is a single transaction that accumulates enough row writes
// to escalate successfully (no competitors).
func DemoEscalationOK(tables []TableSpec) []*Script {
	t := tables[1].Name // watches
	s := &Script{ID: 3100, Name: "escalate-ok"}
	for i := 0; i < 12; i++ {
		s.Steps = append(s.Steps, Step{Kind: OpWrite, Table: t, Row: 100 + i, Value: fmt.Sprintf("esc-ok-%d", i)})
	}
	s.Steps = append(s.Steps, Step{Kind: OpCommit})
	return []*Script{s}
}

// DemoMemoryPressure is one long-lived big holder: it writes rows in blocks
// with pauses between blocks so the lock-table budget crosses the high
// watermark repeatedly. With no competitors the pressure escalations of the
// biggest (only) holder are granted immediately and release the row locks.
func DemoMemoryPressure(table string, blocks, rowsPerBlock, pauseMS int) []*Script {
	s := &Script{ID: 5000, Name: "memory-big-holder"}
	row := 0
	for b := 0; b < blocks; b++ {
		for i := 0; i < rowsPerBlock; i++ {
			s.Steps = append(s.Steps, Step{
				Kind: OpWrite, Table: table, Row: row,
				Value: fmt.Sprintf("mp-b%d-r%d", b, row),
			})
			row++
		}
		// Pause after every block (including the last) so the pressure loop
		// gets a tick while the accumulated locks are still held.
		s.Steps = append(s.Steps, Step{Kind: OpPause, Pause: time.Duration(pauseMS) * time.Millisecond})
	}
	s.Steps = append(s.Steps, Step{Kind: OpCommit})
	return []*Script{s}
}

// GeneratePressure builds many transactions each locking many distinct rows so
// the lock-table memory budget approaches its limit and pressure escalation
// of the biggest holder kicks in.
func GeneratePressure(cfg GenConfig, rowsPerTxn int) []*Script {
	rng := rand.New(rand.NewSource(cfg.Seed))
	scripts := make([]*Script, 0, cfg.Txns)
	for id := 0; id < cfg.Txns; id++ {
		s := &Script{ID: int64(4000 + id), Name: fmt.Sprintf("pressure-%03d", id)}
		t := cfg.Tables[0]
		// Spread over the hot range with random order to create conflicts.
		rows := rng.Perm(t.Rows)
		for i := 0; i < rowsPerTxn && i < len(rows); i++ {
			s.Steps = append(s.Steps, Step{
				Kind: OpWrite, Table: t.Name, Row: rows[i],
				Value: fmt.Sprintf("p%d-%d", id, i),
			})
		}
		s.Steps = append(s.Steps, Step{Kind: OpCommit})
		scripts = append(scripts, s)
	}
	return scripts
}
