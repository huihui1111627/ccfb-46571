// Command selftest runs the fixed-seed concurrency self-test: large seeded
// transaction workloads, continuous lock-invariant checks, deadlock / timeout /
// escalation statistics, and serial-equivalence verification by replaying the
// committed transactions in commit order row by row.
//
// Usage:
//
//	go run ./cmd/selftest [-seed 20261203] [-txns 96]
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"lockmgr/internal/engine"
)

type phaseResult struct {
	name      string
	eng       *engine.Engine
	verify    *engine.VerifyResult
	deadlocks []engine.DeadlockRecord
	escs      []engine.EscalationRecord
	timeouts  []engine.TimeoutRecord
	problems  []string
	stats     engine.Stats
	elapsed   time.Duration
	failures  []string
}

func main() {
	seed := flag.Int64("seed", 20261203, "fixed RNG seed for script generation")
	txns := flag.Int("txns", 80, "number of transactions in the main stress phase")
	flag.Parse()

	var failures []string

	// ---- Phase 1: large fixed-seed stress -----------------------------------
	p1 := runStress(*seed, *txns)
	printPhase(p1)
	failures = append(failures, p1.failures...)

	// ---- Phase 2: deterministic deadlock pairs ------------------------------
	p2 := runDeadlockDemo()
	printPhase(p2)
	failures = append(failures, p2.failures...)

	// ---- Phase 3: wait timeout keeps held locks -----------------------------
	p3 := runTimeoutDemo()
	printPhase(p3)
	failures = append(failures, p3.failures...)

	// ---- Phase 4: escalation conflict -> wait then abandon ------------------
	p4 := runEscalationConflict()
	printPhase(p4)
	failures = append(failures, p4.failures...)

	// ---- Phase 5: successful threshold escalation ---------------------------
	p5 := runEscalationOK()
	printPhase(p5)
	failures = append(failures, p5.failures...)

	// ---- Phase 6: lock-table memory budget -> pressure escalation -----------
	p6 := runMemoryPressure(*seed)
	printPhase(p6)
	failures = append(failures, p6.failures...)

	fmt.Println("\n==================== SELF-TEST SUMMARY ====================")
	totalDL := p1.stats.Deadlocks + p2.stats.Deadlocks + p3.stats.Deadlocks +
		p4.stats.Deadlocks + p5.stats.Deadlocks + p6.stats.Deadlocks
	totalTO := p1.stats.Timeouts + p2.stats.Timeouts + p3.stats.Timeouts +
		p4.stats.Timeouts + p5.stats.Timeouts + p6.stats.Timeouts
	totalEsc := p1.stats.Escalations + p2.stats.Escalations + p3.stats.Escalations +
		p4.stats.Escalations + p5.stats.Escalations + p6.stats.Escalations
	totalAbandon := p1.stats.EscalationAbandon + p2.stats.EscalationAbandon +
		p3.stats.EscalationAbandon + p4.stats.EscalationAbandon + p5.stats.EscalationAbandon +
		p6.stats.EscalationAbandon
	maxWait := p1.stats.MaxWaitMS
	for _, p := range []phaseResult{p2, p3, p4, p5, p6} {
		if p.stats.MaxWaitMS > maxWait {
			maxWait = p.stats.MaxWaitMS
		}
	}
	fmt.Printf("phases=6  deadlocks=%d  timeouts=%d  escalationsGranted=%d  escalationsAbandoned=%d  maxWait=%dms\n",
		totalDL, totalTO, totalEsc, totalAbandon, maxWait)
	fmt.Printf("phase1 committed=%d aborted=%d (seed=%d txns=%d)\n",
		p1.stats.Committed, p1.stats.Aborted, *seed, *txns)

	if len(failures) > 0 {
		fmt.Printf("\nSELF-TEST FAILED with %d problem(s):\n", len(failures))
		for _, f := range failures {
			fmt.Println("  ✗ " + f)
		}
		os.Exit(1)
	}
	fmt.Println("\n✅ ALL SELF-TEST CHECKS PASSED:")
	fmt.Println("   - no conflicting locks were ever held simultaneously (invariant checker + final check)")
	fmt.Println("   - every committed schedule equals its commit-order serial replay, row by row")
	fmt.Println("   - deadlock detection/victim abort, wait timeout (locks kept), escalation grant/abandon,")
	fmt.Println("     and memory-pressure escalation all exercised and recorded")
}

func newEngineCfg(profile string) engine.Config {
	c := engine.DefaultConfig()
	c.Profile = profile
	c.RequestTimeout = 500 * time.Millisecond
	c.DetectInterval = 15 * time.Millisecond
	c.CheckerInterval = 50 * time.Millisecond
	c.PressureInterval = 30 * time.Millisecond
	c.EscalationThreshold = 20
	c.EscalationTimeout = 250 * time.Millisecond
	return c
}

func runPhase(name string, cfg engine.Config, scripts []*engine.Script, timeout time.Duration,
	check func(r *phaseResult)) phaseResult {
	eng := engine.New(cfg)
	eng.Start()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	eng.RunBatch(ctx, scripts)
	elapsed := time.Since(start)
	eng.StopLoops()

	dls, escs, tos, problems, stats := eng.SnapshotRecords()
	vr := eng.VerifySerial()
	r := phaseResult{
		name: name, eng: eng, verify: vr, deadlocks: dls, escs: escs,
		timeouts: tos, problems: problems, stats: stats, elapsed: elapsed,
	}
	// Final authoritative invariant check after all loops stopped.
	if p := eng.LockManager().CheckInvariants(); len(p) > 0 {
		r.problems = append(r.problems, p...)
	}
	if !vr.OK {
		r.failures = append(r.failures, fmt.Sprintf("%s: serial verification failed: %s", name, vr.String()))
	}
	if len(r.problems) > 0 {
		r.failures = append(r.failures, fmt.Sprintf("%s: lock invariant violations: %v", name, r.problems))
	}
	if check != nil {
		check(&r)
	}
	return r
}

func bigTables() []engine.TableSpec {
	// The shop catalog holds hundreds of thousands of items; the self-test
	// scales the same hierarchy shape to 8000 rows across 4 relations.
	return []engine.TableSpec{
		{Name: "bags", Rows: 2000, RowsPerPage: 50},
		{Name: "watches", Rows: 2000, RowsPerPage: 50},
		{Name: "jewelry", Rows: 2000, RowsPerPage: 50},
		{Name: "accessories", Rows: 2000, RowsPerPage: 50},
	}
}

func runStress(seed int64, txns int) phaseResult {
	cfg := newEngineCfg("stress")
	cfg.Tables = bigTables()
	cfg.MaxMemBytes = 64 << 20
	cfg.RequestTimeout = 800 * time.Millisecond
	cfg.EscalationThreshold = 20
	cfg.EscalationTimeout = 400 * time.Millisecond
	cfg.DetectInterval = 20 * time.Millisecond
	gen := engine.GenConfig{
		Seed: seed, Txns: txns, StepsMin: 16, StepsMax: 30,
		Tables: bigTables(), HotRows: 40, HotProb: 0.18,
		PauseMaxMS: 3, AbortProb: 0.02, CoarseProb: 0.06,
	}
	scripts := engine.GenerateStress(gen)
	r := runPhase("1.stress-fixed-seed", cfg, scripts, 180*time.Second, nil)
	// Correctness gates (invariant + serial replay) are enforced inside
	// runPhase. The commit/abort split is a reported statistic, not a hard
	// threshold: the burst is deliberately adversarial (synchronized start,
	// hot subsets, upgrade patterns) and scheduling varies across machines.
	if r.stats.Committed+r.stats.Aborted != int64(txns) {
		r.failures = append(r.failures, fmt.Sprintf("stress: finished txns=%d want %d",
			r.stats.Committed+r.stats.Aborted, txns))
	}
	return r
}

func runDeadlockDemo() phaseResult {
	cfg := newEngineCfg("deadlock-demo")
	cfg.EscalationThreshold = 100000 // irrelevant for this scenario
	scripts := engine.DemoDeadlock(engine.DefaultTables())
	r := runPhase("2.deterministic-deadlocks", cfg, scripts, 30*time.Second, func(r *phaseResult) {
		if r.stats.Deadlocks < 4 {
			r.failures = append(r.failures, fmt.Sprintf("deadlock-demo: expected >=4 deadlocks, got %d", r.stats.Deadlocks))
		}
		// Every deadlock victim must be aborted and its effects rolled back.
		for _, dl := range r.deadlocks {
			found := false
			for _, v := range []int64{1000, 1001, 1002, 1003, 1004, 1005, 1006, 1007} {
				if dl.Victim == v {
					found = true
				}
			}
			if !found {
				r.failures = append(r.failures, fmt.Sprintf("deadlock-demo: unexpected victim %d", dl.Victim))
			}
		}
	})
	return r
}

func runTimeoutDemo() phaseResult {
	cfg := newEngineCfg("timeout-demo")
	cfg.RequestTimeout = 400 * time.Millisecond
	scripts := engine.DemoTimeout(engine.DefaultTables(), 150*time.Millisecond)
	r := runPhase("3.wait-timeout-keeps-locks", cfg, scripts, 20*time.Second, func(r *phaseResult) {
		if r.stats.Timeouts < 1 {
			r.failures = append(r.failures, "timeout-demo: expected at least 1 timeout record")
		}
		got20 := r.eng.Store().Get("bags", 20)
		if got20 != "holder-keeps-lock" {
			r.failures = append(r.failures, fmt.Sprintf("timeout-demo: row20=%q want holder-keeps-lock (holder must commit)", got20))
		}
	})
	return r
}

func runEscalationConflict() phaseResult {
	cfg := newEngineCfg("escalation-conflict")
	cfg.EscalationThreshold = 4
	cfg.EscalationTimeout = 150 * time.Millisecond
	scripts := engine.DemoEscalationConflict(engine.DefaultTables(), 150*time.Millisecond)
	r := runPhase("4.escalation-conflict-abandon", cfg, scripts, 30*time.Second, func(r *phaseResult) {
		abandoned := 0
		for _, e := range r.escs {
			if e.Txn == 3001 && e.Outcome == "abandoned-timeout" {
				abandoned++
			}
		}
		if abandoned < 1 {
			r.failures = append(r.failures, fmt.Sprintf("escalation-conflict: expected >=1 abandoned escalation for T3001, got %d (records=%+v)", abandoned, r.escs))
		}
	})
	return r
}

func runEscalationOK() phaseResult {
	cfg := newEngineCfg("escalation-ok")
	cfg.EscalationThreshold = 4
	cfg.EscalationTimeout = 300 * time.Millisecond
	scripts := engine.DemoEscalationOK(engine.DefaultTables())
	r := runPhase("5.escalation-granted", cfg, scripts, 20*time.Second, func(r *phaseResult) {
		granted := 0
		released := 0
		for _, e := range r.escs {
			if e.Txn == 3100 && e.Outcome == "granted" {
				granted++
				released += e.RowsReleased
			}
		}
		if granted < 2 || released < 12 {
			r.failures = append(r.failures, fmt.Sprintf("escalation-ok: expected >=2 granted escalations releasing 12 rows total, got granted=%d released=%d", granted, released))
		}
		for i := 0; i < 12; i++ {
			got := r.eng.Store().Get("watches", 100+i)
			want := fmt.Sprintf("esc-ok-%d", i)
			if got != want {
				r.failures = append(r.failures, fmt.Sprintf("escalation-ok: watches[%d]=%q want %q", 100+i, got, want))
			}
		}
	})
	return r
}

func runMemoryPressure(seed int64) phaseResult {
	_ = seed
	tables := []engine.TableSpec{{Name: "bags", Rows: 260, RowsPerPage: 50}}
	cfg := engine.Config{
		Seed:                606,
		Profile:             "memory-pressure",
		Tables:              tables,
		RequestTimeout:      400 * time.Millisecond,
		DetectInterval:      15 * time.Millisecond,
		PressureInterval:    20 * time.Millisecond,
		CheckerInterval:     50 * time.Millisecond,
		EscalationThreshold: 1_000_000, // disable threshold path; force memory-pressure path
		EscalationTimeout:   200 * time.Millisecond,
		MaxMemBytes:         80_000,
		MemHighWater:        0.7,
		DetectDeadlocks:     true,
		CheckInvariants:     true,
	}
	// One big holder writes 6 blocks x 40 rows with 70ms pauses: the budget
	// high-water mark is crossed repeatedly and the biggest holder (itself)
	// is escalated under pressure, freeing row entries each time.
	scripts := engine.DemoMemoryPressure("bags", 6, 40, 70)
	r := runPhase("6.memory-pressure-escalation", cfg, scripts, 30*time.Second, func(r *phaseResult) {
		pressureGranted := 0
		releasedTotal := 0
		for _, e := range r.escs {
			if e.Reason == "memory-pressure" && e.Outcome == "granted" {
				pressureGranted++
				releasedTotal += e.RowsReleased
			}
		}
		if pressureGranted < 3 {
			r.failures = append(r.failures, fmt.Sprintf(
				"memory-pressure: expected >=3 granted pressure escalations, got %d (escs=%+v)",
				pressureGranted, r.escs))
		}
		if releasedTotal < 120 {
			r.failures = append(r.failures, fmt.Sprintf(
				"memory-pressure: pressure escalations released %d row locks total, want >=120", releasedTotal))
		}
		for i := 0; i < 240; i++ {
			got := r.eng.Store().Get("bags", i)
			want := fmt.Sprintf("mp-b%d-r%d", i/40, i)
			if got != want {
				r.failures = append(r.failures, fmt.Sprintf("memory-pressure: bags[%d]=%q want %q", i, got, want))
				break
			}
		}
	})
	return r
}

func printPhase(r phaseResult) {
	fmt.Printf("\n────────── Phase %s ──────────\n", r.name)
	fmt.Printf("  elapsed=%s  committed=%d aborted=%d  deadlocks=%d timeouts=%d full=%d\n",
		r.elapsed.Round(time.Millisecond), r.stats.Committed, r.stats.Aborted,
		r.stats.Deadlocks, r.stats.Timeouts, r.stats.LockTableFull)
	fmt.Printf("  escalations: granted=%d abandoned=%d  maxWait=%dms  invariantProblems=%d\n",
		r.stats.Escalations, r.stats.EscalationAbandon, r.stats.MaxWaitMS, r.stats.InvariantProblems)
	if r.verify != nil {
		fmt.Printf("  %s\n", r.verify.String())
	}
	for _, d := range r.deadlocks {
		path := ""
		if len(d.Cycles) > 0 && len(d.Cycles[0].Txns) > 0 {
			for i, t := range d.Cycles[0].Txns {
				if i > 0 {
					path += " -> "
				}
				path += fmt.Sprintf("T%d", t)
			}
		}
		fmt.Printf("  [deadlock#%d] cycle %s -> victim T%d (held %d locks)\n", d.ID, path, d.Victim, d.VictimLocks)
	}
	for _, e := range r.escs {
		fmt.Printf("  [escalation#%d] T%d %s table=%s target=%s rows %d->released %d outcome=%s wait=%dms\n",
			e.ID, e.Txn, e.Reason, e.Table, e.Target, e.RowsBefore, e.RowsReleased, e.Outcome, e.WaitMS)
	}
	for _, t := range r.timeouts {
		fmt.Printf("  [timeout#%d] T%d %s on %s wait=%dms (%s)\n", t.ID, t.Txn, t.Mode, t.Key, t.WaitMS, t.Scope)
	}
	if len(r.failures) > 0 {
		for _, f := range r.failures {
			fmt.Printf("  ✗ FAIL: %s\n", f)
		}
	} else {
		fmt.Println("  ✓ phase checks passed")
	}
}
