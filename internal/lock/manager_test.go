package lock

import (
	"context"
	"errors"
	"testing"
	"time"
)

func goAcquire(m *Manager, txn int64, key string, mode Mode, timeout time.Duration) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- m.Acquire(context.Background(), txn, key, mode, timeout) }()
	return ch
}

func waitQueueLen(t *testing.T, m *Manager, key string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap := m.Snapshot()
		for _, r := range snap.Resources {
			if r.Key == key && len(r.Waiters) == want {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("queue length on %s never reached %d", key, want)
}

func waitErr(t *testing.T, ch <-chan error, want error) {
	t.Helper()
	select {
	case err := <-ch:
		if want == nil {
			if err != nil {
				t.Fatalf("acquire returned unexpected error: %v", err)
			}
			return
		}
		if !errors.Is(err, want) {
			t.Fatalf("acquire err=%v want %v", err, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("acquire did not return in time")
	}
}

func TestCompatibilityMatrix(t *testing.T) {
	// The documented matrix must be symmetric and implement the key rules.
	for h := ModeIS; h <= ModeX; h++ {
		for r := ModeIS; r <= ModeX; r++ {
			if Compatible(h, r) != Compatible(r, h) {
				t.Fatalf("matrix not symmetric: %s vs %s", h, r)
			}
		}
	}
	cases := []struct {
		h, r Mode
		want bool
	}{
		{ModeS, ModeS, true}, {ModeS, ModeX, false}, {ModeX, ModeS, false},
		{ModeX, ModeX, false}, {ModeS, ModeU, true}, {ModeU, ModeS, true},
		{ModeU, ModeU, false}, {ModeU, ModeX, false},
		{ModeIS, ModeX, false}, {ModeIX, ModeS, false}, {ModeS, ModeIX, false},
		{ModeIS, ModeIX, true}, {ModeIX, ModeIX, true},
		{ModeS, ModeSIX, false}, {ModeSIX, ModeIS, true}, {ModeSIX, ModeS, false},
	}
	for _, c := range cases {
		if got := Compatible(c.h, c.r); got != c.want {
			t.Errorf("Compatible(%s,%s)=%v want %v", c.h, c.r, got, c.want)
		}
	}
	// Merge / upgrade semantics.
	if Merge(ModeS, ModeX) != ModeX {
		t.Fatal("S + X must merge to X")
	}
	if Merge(ModeU, ModeX) != ModeX {
		t.Fatal("U + X must merge to X")
	}
	if Merge(ModeIS, ModeS) != ModeS {
		t.Fatal("IS + S must merge to S")
	}
	if Merge(ModeS, ModeIX) != ModeSIX {
		t.Fatal("S + IX must merge to SIX")
	}
	if Merge(ModeIS, ModeIX) != ModeIX {
		t.Fatal("IS + IX must merge to IX")
	}
}

func TestFIFOBatchingAndNoWriterStarvation(t *testing.T) {
	m := New(Config{})
	rk := RowKey("bags", "p0", "r0")
	if err := m.Acquire(context.Background(), 1, rk, ModeS, 0); err != nil {
		t.Fatal(err)
	}
	// T2 (X) is the blocked head; T3 (S) arrives behind it.
	ch2 := goAcquire(m, 2, rk, ModeX, 5*time.Second)
	waitQueueLen(t, m, rk, 1)
	ch3 := goAcquire(m, 3, rk, ModeS, 5*time.Second)
	waitQueueLen(t, m, rk, 2)

	// Give the scheduler a moment; T3 must not overtake the blocked writer T2.
	time.Sleep(80 * time.Millisecond)
	snap := m.Snapshot()
	var res *ResourceSnap
	for i := range snap.Resources {
		if snap.Resources[i].Key == rk {
			res = &snap.Resources[i]
		}
	}
	if res == nil || len(res.Grants) != 1 || res.Grants[0].Txn != 1 {
		t.Fatalf("expected only T1 S granted, got %+v", res)
	}
	if len(res.Waiters) != 2 || res.Waiters[0].Txn != 2 || res.Waiters[1].Txn != 3 {
		t.Fatalf("queue order wrong: %+v", res.Waiters)
	}

	// Release T1: T2 X is granted as head; T3 still cannot pass.
	m.Release(1, rk)
	waitErr(t, ch2, nil)
	time.Sleep(60 * time.Millisecond)
	select {
	case err := <-ch3:
		t.Fatalf("T3 overtook writer T2: err=%v", err)
	default:
	}
	snap = m.Snapshot()
	for _, r := range snap.Resources {
		if r.Key == rk {
			if len(r.Grants) != 1 || r.Grants[0].Txn != 2 || r.Grants[0].Mode != "X" {
				t.Fatalf("expected T2 X granted, got %+v", r.Grants)
			}
			if len(r.Waiters) != 1 || r.Waiters[0].Txn != 3 {
				t.Fatalf("expected T3 still queued, got %+v", r.Waiters)
			}
		}
	}
	// T2 releases -> T3 S batch grant.
	m.Release(2, rk)
	waitErr(t, ch3, nil)
}

func TestCompatibleReadersBatchGrant(t *testing.T) {
	m := New(Config{})
	rk := TableKey("bags")
	// X holder blocks two S waiters; release -> both S granted together.
	if err := m.Acquire(context.Background(), 9, rk, ModeX, 0); err != nil {
		t.Fatal(err)
	}
	c1 := goAcquire(m, 1, rk, ModeS, 5*time.Second)
	c2 := goAcquire(m, 2, rk, ModeS, 5*time.Second)
	waitQueueLen(t, m, rk, 2)
	m.Release(9, rk)
	waitErr(t, c1, nil)
	waitErr(t, c2, nil)
	snap := m.Snapshot()
	for _, r := range snap.Resources {
		if r.Key == rk {
			if len(r.Grants) != 2 {
				t.Fatalf("expected 2 S grants, got %+v", r.Grants)
			}
		}
	}
}

func TestUpgradeDeadlockCycleDetectionAndVictimRelease(t *testing.T) {
	m := New(Config{})
	r1 := RowKey("t", "p0", "r1")
	r2 := RowKey("t", "p0", "r2")
	if err := m.Acquire(context.Background(), 1, r1, ModeS, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.Acquire(context.Background(), 2, r2, ModeS, 0); err != nil {
		t.Fatal(err)
	}
	// T1 wants X on r2 (held by T2 S); T2 wants X on r1 (held by T1 S).
	c1 := goAcquire(m, 1, r2, ModeX, 5*time.Second)
	c2 := goAcquire(m, 2, r1, ModeX, 5*time.Second)

	deadline := time.Now().Add(2 * time.Second)
	var cycles []Cycle
	for time.Now().Before(deadline) {
		cycles = m.FindDeadlocks()
		if len(cycles) > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(cycles) == 0 {
		t.Fatal("expected deadlock cycle to be detected")
	}
	got := map[int64]bool{}
	for _, tx := range cycles[0].Txns {
		got[tx] = true
	}
	if !got[1] || !got[2] {
		t.Fatalf("cycle %v does not contain T1/T2", cycles[0].Txns)
	}
	if problems := m.CheckInvariants(); len(problems) > 0 {
		t.Fatalf("invariant problems: %v", problems)
	}

	// Detector-style victim abort of T1.
	m.ReleaseAll(1, ErrTxnAborted)
	waitErr(t, c1, ErrTxnAborted)
	waitErr(t, c2, nil) // T2's upgrade proceeds after T1 releases r1
}

func TestTimeoutAbandonsOnlyRequest(t *testing.T) {
	m := New(Config{})
	rk := RowKey("t", "p0", "r9")
	if err := m.Acquire(context.Background(), 1, rk, ModeX, 0); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := m.Acquire(context.Background(), 2, rk, ModeS, 60*time.Millisecond)
	if !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("want ErrWaitTimeout, got %v", err)
	}
	if d := time.Since(start); d < 50*time.Millisecond || d > 150*time.Millisecond {
		t.Fatalf("timeout waited %v", d)
	}
	// T1's lock is untouched.
	snap := m.Snapshot()
	for _, r := range snap.Resources {
		if r.Key == rk {
			if len(r.Grants) != 1 || r.Grants[0].Txn != 1 || r.Grants[0].Mode != "X" {
				t.Fatalf("holder locks changed after timeout: %+v", r.Grants)
			}
			if len(r.Waiters) != 0 {
				t.Fatalf("timed-out node left in queue: %+v", r.Waiters)
			}
		}
	}
	m.Release(1, rk)
	if err := m.Acquire(context.Background(), 2, rk, ModeS, time.Second); err != nil {
		t.Fatalf("T2 reacquire after release failed: %v", err)
	}
}

func TestMemoryCapHardBackstop(t *testing.T) {
	cfg := Config{MaxMemBytes: DefaultResourceBytes + DefaultWaitBytes + DefaultLockBytes}
	m := New(cfg)
	// First request fits exactly.
	if err := m.Acquire(context.Background(), 1, TableKey("a"), ModeS, 0); err != nil {
		t.Fatalf("first acquire should fit budget: %v", err)
	}
	// A second resource/grant would exceed the budget.
	err := m.Acquire(context.Background(), 2, TableKey("b"), ModeS, 100*time.Millisecond)
	if !errors.Is(err, ErrLockTableFull) {
		t.Fatalf("want ErrLockTableFull, got %v", err)
	}
	used, max := m.MemUsage()
	if max != cfg.MaxMemBytes {
		t.Fatalf("max=%d want %d", max, cfg.MaxMemBytes)
	}
	if used > max+DefaultLockBytes { // snapshot accounting may include the just-created resource
		t.Fatalf("used=%d unexpectedly far above max=%d", used, max)
	}
}

func TestTableLockConflictJudgedAtTableLevel(t *testing.T) {
	// Simulate the hierarchy protocol: T1 holds table IX (one entry) plus
	// many row X locks; a table X request must conflict immediately based on
	// the single table-level entry, without any row scan API.
	m := New(Config{})
	tk := TableKey("bags")
	m.EnsureResource(tk, LevelTable, "bags", "", "")
	if err := m.Acquire(context.Background(), 1, tk, ModeIX, 0); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		rk := RowKey("bags", "p0", itoaTest(i))
		m.EnsureResource(rk, LevelRow, "bags", "p0", itoaTest(i))
		if err := m.Acquire(context.Background(), 1, rk, ModeX, 0); err != nil {
			t.Fatal(err)
		}
	}
	if n := m.LockCount(1); n != 201 {
		t.Fatalf("T1 lock entries=%d want 201 (1 table + 200 rows)", n)
	}
	// T2 table X cannot be granted: table grant map has exactly T1's IX.
	err := m.Acquire(context.Background(), 2, tk, ModeX, 80*time.Millisecond)
	if !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("table X should conflict with T1 IX, got %v", err)
	}
	// After T1 releases everything, T2 table X succeeds.
	m.ReleaseAll(1, nil)
	if err := m.Acquire(context.Background(), 2, tk, ModeX, time.Second); err != nil {
		t.Fatalf("table X after release failed: %v", err)
	}
}

func itoaTest(n int) string {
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
