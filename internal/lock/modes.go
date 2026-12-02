// Package lock implements a multi-granularity lock manager for a relational
// store. Resources form a table -> page -> row hierarchy.
//
// Lock modes
//
//	IS   Intent Shared        — some descendant will be read (S at a finer level)
//	IX   Intent Exclusive     — some descendant will be written / upgraded
//	S    Shared              — read the whole resource
//	U    Update              — read now, intent to upgrade to X (only one U
//	                           holder per resource; this staggers the classic
//	                           "read-then-write" deadlock at read time)
//	SIX  Shared + Intent Exclusive — hold S on the whole resource and IX below
//	X    Exclusive           — no other lock may coexist
//
// The compatibility relation is symmetric: Compatible(a,b) == Compatible(b,a).
//
//	held \ requested  IS   IX   S    U    SIX  X
//	IS                Y    Y    Y    Y    Y    N
//	IX                Y    Y    N    N    N    N
//	S                 Y    N    Y    Y    N    N
//	U                 Y    N    Y    N    N    N
//	SIX               Y    N    N    N    N    N
//	X                 N    N    N    N    N    N
package lock

import "fmt"

// Mode is a lock mode.
type Mode uint8

const (
	ModeNone Mode = iota
	ModeIS
	ModeIX
	ModeS
	ModeU
	ModeSIX
	ModeX
)

// String returns the short code shown in the UI / logs.
func (m Mode) String() string {
	switch m {
	case ModeIS:
		return "IS"
	case ModeIX:
		return "IX"
	case ModeS:
		return "S"
	case ModeU:
		return "U"
	case ModeSIX:
		return "SIX"
	case ModeX:
		return "X"
	default:
		return "?"
	}
}

// Name returns a human readable Chinese label.
func (m Mode) Name() string {
	switch m {
	case ModeIS:
		return "意向读(IS)"
	case ModeIX:
		return "意向写(IX)"
	case ModeS:
		return "读锁(S)"
	case ModeU:
		return "更新锁(U)"
	case ModeSIX:
		return "共享意向写(SIX)"
	case ModeX:
		return "写锁(X)"
	default:
		return "无"
	}
}

// compatibleTable[held][requested] — see package doc for the full rule set.
var compatibleTable = [7][7]bool{
	//          None   IS     IX     S      U      SIX    X
	/*None*/ {true, true, true, true, true, true, true},
	/*IS*/ {true, true, true, true, true, true, false},
	/*IX*/ {true, true, true, false, false, false, false},
	/*S*/ {true, true, false, true, true, false, false},
	/*U*/ {true, true, false, true, false, false, false},
	/*SIX*/ {true, true, false, false, false, false, false},
	/*X*/ {true, false, false, false, false, false, false},
}

// Compatible reports whether a lock already held in mode held can coexist
// with a new request for mode requested (belonging to a different
// transaction). The matrix is symmetric.
func Compatible(held, requested Mode) bool {
	if held == ModeNone || requested == ModeNone {
		return true
	}
	return compatibleTable[held][requested]
}

// Merge combines two modes held by the SAME transaction on the same resource
// (e.g. it holds IS on a table and now requests S, or holds S and requests X
// as an upgrade). The result is the single effective mode the transaction
// holds afterwards.
func Merge(a, b Mode) Mode {
	if a == ModeNone {
		return b
	}
	if b == ModeNone {
		return a
	}
	if a == b {
		return a
	}
	// X is the strongest and absorbs everything.
	if a == ModeX || b == ModeX {
		return ModeX
	}
	// U means "S with intent to become X"; merging with read-ish modes keeps U.
	if a == ModeU || b == ModeU {
		other := b
		if a == ModeU {
			other = b
		} else {
			other = a
		}
		switch other {
		case ModeS, ModeIS, ModeNone:
			return ModeU
		case ModeIX, ModeSIX, ModeU:
			// U plus write intent at the same resource is effectively
			// exclusive intent; the next upgrade turns it into X anyway.
			return ModeSIX
		}
		return ModeU
	}
	// S + IX (or IX + S) = SIX.
	if (a == ModeS && b == ModeIX) || (a == ModeIX && b == ModeS) {
		return ModeSIX
	}
	// S + S-ish / intent upgrades.
	if a == ModeS || b == ModeS {
		// S combined with IS stays S; S combined with SIX stays SIX (handled).
		if a == ModeSIX || b == ModeSIX {
			return ModeSIX
		}
		return ModeS
	}
	if a == ModeSIX || b == ModeSIX {
		return ModeSIX
	}
	// Intent-only combinations collapse to the stronger intent.
	if a == ModeIX || b == ModeIX {
		return ModeIX
	}
	return maxMode(a, b)
}

// Covers reports whether a lock in mode held already satisfies a request for
// mode want without any change (used by escalation bookkeeping).
func Covers(held, want Mode) bool {
	if held == want {
		return true
	}
	switch want {
	case ModeIS:
		return held == ModeIS || held == ModeS || held == ModeU || held == ModeSIX || held == ModeX
	case ModeS:
		return held == ModeS || held == ModeU || held == ModeSIX || held == ModeX
	case ModeIX:
		return held == ModeIX || held == ModeSIX || held == ModeX
	case ModeU:
		return held == ModeU || held == ModeX
	case ModeSIX:
		return held == ModeSIX || held == ModeX
	case ModeX:
		return held == ModeX
	}
	return false
}

func maxMode(a, b Mode) Mode {
	if a > b {
		return a
	}
	return b
}

// Level identifies which granularity a resource sits at.
type Level uint8

const (
	LevelTable Level = 0
	LevelPage  Level = 1
	LevelRow   Level = 2
)

func (l Level) String() string {
	switch l {
	case LevelTable:
		return "table"
	case LevelPage:
		return "page"
	case LevelRow:
		return "row"
	default:
		return "?"
	}
}

// Resource keys are hierarchical strings so the manager stays generic while
// UI / logs can parse labels back out.
func TableKey(table string) string      { return "t:" + table }
func PageKey(table, page string) string { return "p:" + table + ":" + page }
func RowKey(table, page, row string) string {
	return "r:" + table + ":" + page + ":" + row
}

// ParseKey splits a resource key into level and labels.
func ParseKey(key string) (Level, string, string, string, error) {
	if len(key) < 2 || key[1] != ':' {
		return 0, "", "", "", fmt.Errorf("bad resource key %q", key)
	}
	kind := key[0]
	rest := key[2:]
	switch kind {
	case 't':
		return LevelTable, rest, "", "", nil
	case 'p':
		// p:<table>:<page>
		for i := 0; i < len(rest); i++ {
			if rest[i] == ':' {
				return LevelPage, rest[:i], rest[i+1:], "", nil
			}
		}
		return 0, "", "", "", fmt.Errorf("bad page key %q", key)
	case 'r':
		// r:<table>:<page>:<row>
		first := -1
		for i := 0; i < len(rest); i++ {
			if rest[i] == ':' {
				first = i
				break
			}
		}
		if first < 0 {
			return 0, "", "", "", fmt.Errorf("bad row key %q", key)
		}
		table := rest[:first]
		tail := rest[first+1:]
		second := -1
		for i := 0; i < len(tail); i++ {
			if tail[i] == ':' {
				second = i
				break
			}
		}
		if second < 0 {
			return 0, "", "", "", fmt.Errorf("bad row key %q", key)
		}
		page := tail[:second]
		row := tail[second+1:]
		return LevelRow, table, page, row, nil
	}
	return 0, "", "", "", fmt.Errorf("unknown key kind %q", key)
}

// AncestorMode returns the intent mode a transaction must hold on the
// ancestors of a resource locked in mode m. Read-like leaf locks (S) use IS;
// update/write locks (U/X) use IX.
func AncestorMode(m Mode) Mode {
	switch m {
	case ModeX, ModeU, ModeIX, ModeSIX:
		return ModeIX
	default:
		return ModeIS
	}
}
