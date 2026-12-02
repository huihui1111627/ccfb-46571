package engine

import (
	"fmt"
	"strings"

	"lockmgr/internal/store"
)

// VerifyResult is the outcome of the serial-equivalence check.
//
// Because the manager enforces two-phase locking (all locks are held until
// commit; escalation replaces row locks with an equally-strong table lock held
// to commit), the commit order of committed transactions is a valid serial
// order for the schedule. We replay every committed transaction's actually
// executed operation log in that order against a fresh store and compare:
//   - every observed read value during replay with the value recorded live;
//   - every final row value with the live store (aborted transactions were
//     rolled back via before-images).
type VerifyResult struct {
	OK           bool     `json:"ok"`
	SerialOrder  []int64  `json:"serialOrder"`
	ReadChecks   int      `json:"readChecks"`
	WriteChecks  int      `json:"writeChecks"`
	RowsCompared int      `json:"rowsCompared"`
	Mismatches   []string `json:"mismatches"`
}

func (r *VerifyResult) String() string {
	var b strings.Builder
	if r.OK {
		fmt.Fprintf(&b, "VERIFY OK: serial order = %v; read observations checked=%d; writes replayed=%d; rows compared=%d\n",
			r.SerialOrder, r.ReadChecks, r.WriteChecks, r.RowsCompared)
		return b.String()
	}
	fmt.Fprintf(&b, "VERIFY FAILED: %d mismatch(es)\n", len(r.Mismatches))
	for _, m := range r.Mismatches {
		b.WriteString("  - " + m + "\n")
	}
	return b.String()
}

// VerifySerial runs the replay check described above.
func (e *Engine) VerifySerial() *VerifyResult {
	res := &VerifyResult{OK: true}
	order := e.CommittedOrder()
	res.SerialOrder = order

	// Fresh store with the same deterministic initial data.
	replay := store.New()
	for _, name := range e.cfg.Tables {
		replay.AddTable(name.Name, name.RowsPerPage, e.initial[name.Name])
	}

	for _, txnID := range order {
		ops := e.TxnOps(txnID)
		for _, op := range ops {
			switch op.Kind {
			case OpRead, OpReadForUpdate:
				got := replay.Get(op.Table, op.Row)
				res.ReadChecks++
				if got != op.Value {
					res.OK = false
					res.Mismatches = append(res.Mismatches, fmt.Sprintf(
						"T%d read %s[%d]: live observed %q but serial replay in commit order saw %q",
						txnID, op.Table, op.Row, op.Value, got))
				}
			case OpWrite:
				replay.Set(op.Table, op.Row, op.Value)
				res.WriteChecks++
			}
		}
	}

	live := e.st.Snapshot()
	rep := replay.Snapshot()
	for _, ts := range e.cfg.Tables {
		liveRows := live[ts.Name]
		repRows := rep[ts.Name]
		n := len(liveRows)
		if len(repRows) < n {
			n = len(repRows)
		}
		for i := 0; i < n; i++ {
			res.RowsCompared++
			if liveRows[i] != repRows[i] {
				res.OK = false
				res.Mismatches = append(res.Mismatches, fmt.Sprintf(
					"row %s[%d] final value mismatch: live=%q serial-replay=%q",
					ts.Name, i, liveRows[i], repRows[i]))
			}
		}
		if len(liveRows) != len(repRows) {
			res.OK = false
			res.Mismatches = append(res.Mismatches, fmt.Sprintf(
				"table %s row count mismatch: live=%d replay=%d", ts.Name, len(liveRows), len(repRows)))
		}
	}
	return res
}
