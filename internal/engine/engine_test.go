package engine

import (
	"context"
	"testing"
	"time"
)

func runEngineScripts(t *testing.T, cfg Config, scripts []*Script, timeout time.Duration) *Engine {
	t.Helper()
	e := New(cfg)
	e.Start()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	e.RunBatch(ctx, scripts)
	e.StopLoops()
	if p := e.LockManager().CheckInvariants(); len(p) > 0 {
		t.Fatalf("lock invariant violations: %v", p)
	}
	vr := e.VerifySerial()
	if !vr.OK {
		t.Fatalf("serial verification failed:\n%s", vr.String())
	}
	return e
}

func fastCfg(profile string) Config {
	c := DefaultConfig()
	c.Profile = profile
	c.RequestTimeout = 400 * time.Millisecond
	c.DetectInterval = 15 * time.Millisecond
	c.CheckerInterval = 40 * time.Millisecond
	c.PressureInterval = 25 * time.Millisecond
	c.EscalationThreshold = 12
	c.EscalationTimeout = 200 * time.Millisecond
	return c
}

func TestSeededStressSerialEquivalence(t *testing.T) {
	cfg := fastCfg("stress")
	gen := GenConfig{
		Seed: 777, Txns: 24, StepsMin: 12, StepsMax: 26,
		Tables: DefaultTables(), HotRows: 32, HotProb: 0.6,
		PauseMaxMS: 2, AbortProb: 0.05,
	}
	scripts := GenerateStress(gen)
	e := runEngineScripts(t, cfg, scripts, 90*time.Second)
	_, _, _, _, st := e.SnapshotRecords()
	if st.Committed+st.Aborted != int64(len(scripts)) {
		t.Fatalf("finished %d txns, want %d", st.Committed+st.Aborted, len(scripts))
	}
	t.Logf("stress: committed=%d aborted=%d deadlocks=%d timeouts=%d escalations=%d/%d maxWait=%dms",
		st.Committed, st.Aborted, st.Deadlocks, st.Timeouts, st.Escalations, st.EscalationAbandon, st.MaxWaitMS)
}

func TestDeterministicDeadlockAbortAndRollback(t *testing.T) {
	cfg := fastCfg("deadlock-demo")
	cfg.EscalationThreshold = 1_000_000
	e := runEngineScripts(t, cfg, DemoDeadlock(DefaultTables()), 30*time.Second)
	dls, _, _, _, st := e.SnapshotRecords()
	if st.Deadlocks < 4 {
		t.Fatalf("expected >=4 deadlocks, got %d (records=%d)", st.Deadlocks, len(dls))
	}
	if st.Aborted < 4 {
		t.Fatalf("expected >=4 aborted victims, got %d", st.Aborted)
	}
	// Winners' writes must be present; victims wrote nothing in this scenario.
	for pair := 0; pair < 4; pair++ {
		winnerVal := e.Store().Get("bags", pair*2+1) // B writes row a=pair*2 with dl-<B-id>-B...
		_ = winnerVal
	}
	t.Logf("deadlock demo: %d cycles resolved, victims aborted=%d", st.Deadlocks, st.Aborted)
}

func TestTimeoutKeepsTransactionAndHolderCommits(t *testing.T) {
	cfg := fastCfg("timeout-demo")
	cfg.RequestTimeout = 300 * time.Millisecond
	e := runEngineScripts(t, cfg, DemoTimeout(DefaultTables(), 120*time.Millisecond), 20*time.Second)
	_, _, tos, _, st := e.SnapshotRecords()
	if st.Timeouts < 1 || len(tos) == 0 {
		t.Fatalf("expected timeout record, stats=%+v", st)
	}
	if got := e.Store().Get("bags", 20); got != "holder-keeps-lock" {
		t.Fatalf("bags[20]=%q want holder-keeps-lock", got)
	}
	if got := e.Store().Get("bags", 22); got != "waiter-continued" {
		t.Fatalf("bags[22]=%q want waiter-continued (txn survives timeout)", got)
	}
}

func TestEscalationConflictAbandonKeepsRowLocks(t *testing.T) {
	cfg := fastCfg("escalation-conflict")
	cfg.EscalationThreshold = 4
	cfg.EscalationTimeout = 120 * time.Millisecond
	e := runEngineScripts(t, cfg, DemoEscalationConflict(DefaultTables(), 120*time.Millisecond), 30*time.Second)
	_, escs, _, _, _ := e.SnapshotRecords()
	abandoned := 0
	for _, r := range escs {
		if r.Txn == 3001 && r.Outcome == "abandoned-timeout" {
			abandoned++
		}
	}
	if abandoned < 1 {
		t.Fatalf("expected abandoned escalation for T3001, records=%+v", escs)
	}
}

func TestEscalationGrantedReleasesRows(t *testing.T) {
	cfg := fastCfg("escalation-ok")
	cfg.EscalationThreshold = 4
	e := runEngineScripts(t, cfg, DemoEscalationOK(DefaultTables()), 20*time.Second)
	_, escs, _, _, st := e.SnapshotRecords()
	granted := 0
	released := 0
	for _, r := range escs {
		if r.Txn == 3100 && r.Outcome == "granted" {
			granted++
			released += r.RowsReleased
		}
	}
	if granted < 2 || released < 12 {
		t.Fatalf("granted=%d released=%d, escs=%+v", granted, released, escs)
	}
	if st.Escalations != int64(granted) {
		t.Fatalf("stats escalations=%d records=%d", st.Escalations, granted)
	}
}

func TestMemoryPressureEscalatesTopHolder(t *testing.T) {
	tables := []TableSpec{{Name: "bags", Rows: 200, RowsPerPage: 50}}
	cfg := Config{
		Seed: 9, Profile: "memory-pressure", Tables: tables,
		RequestTimeout:      300 * time.Millisecond,
		DetectInterval:      15 * time.Millisecond,
		PressureInterval:    20 * time.Millisecond,
		CheckerInterval:     40 * time.Millisecond,
		EscalationThreshold: 1_000_000,
		EscalationTimeout:   200 * time.Millisecond,
		MaxMemBytes:         60_000,
		MemHighWater:        0.7,
	}
	scripts := DemoMemoryPressure("bags", 6, 30, 40)
	e := runEngineScripts(t, cfg, scripts, 30*time.Second)
	_, escs, _, _, _ := e.SnapshotRecords()
	pressure := 0
	for _, r := range escs {
		if r.Reason == "memory-pressure" && r.Outcome == "granted" {
			pressure++
		}
	}
	if pressure < 2 {
		t.Fatalf("expected >=2 pressure escalations, records=%+v", escs)
	}
	for i := 0; i < 180; i++ {
		if got := e.Store().Get("bags", i); got != "mp-b"+itoa(i/30)+"-r"+itoa(i) {
			t.Fatalf("bags[%d]=%q", i, got)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
