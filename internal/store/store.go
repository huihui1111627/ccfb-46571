// Package store is an in-process relational row store: tables are split into
// fixed-size pages, each page holds rows. Writes are applied directly and
// transactions keep before-images for rollback (the lock manager guarantees
// no conflicting access while a write is in flight).
package store

import "sync"

// Table is a named relation with a fixed number of rows.
type Table struct {
	Name        string
	RowsPerPage int
	Rows        []string
}

// PageIndex returns the page id (0-based) containing row.
func (t *Table) PageIndex(row int) int {
	if t.RowsPerPage <= 0 {
		return 0
	}
	return row / t.RowsPerPage
}

// PageID returns the string page label used in resource keys / UI.
func (t *Table) PageID(row int) string {
	return "p" + itoa(t.PageIndex(row))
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

// Store is the multi-table row store.
type Store struct {
	mu     sync.RWMutex
	tables map[string]*Table
	order  []string
}

// New creates an empty store.
func New() *Store {
	return &Store{tables: make(map[string]*Table)}
}

// AddTable registers a table with initial row values.
func (s *Store) AddTable(name string, rowsPerPage int, initial []string) *Table {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &Table{Name: name, RowsPerPage: rowsPerPage, Rows: append([]string{}, initial...)}
	s.tables[name] = t
	s.order = append(s.order, name)
	return t
}

// Table returns a table by name.
func (s *Store) Table(name string) *Table {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tables[name]
}

// TableNames returns table names in registration order.
func (s *Store) TableNames() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]string{}, s.order...)
}

// Get reads a row value.
func (s *Store) Get(table string, row int) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t := s.tables[table]
	if t == nil || row < 0 || row >= len(t.Rows) {
		return ""
	}
	return t.Rows[row]
}

// Set writes a row and returns the previous value (for undo logs).
func (s *Store) Set(table string, row int, value string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tables[table]
	old := t.Rows[row]
	t.Rows[row] = value
	return old
}

// Restore writes a value back during rollback.
func (s *Store) Restore(table string, row int, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t := s.tables[table]; t != nil && row >= 0 && row < len(t.Rows) {
		t.Rows[row] = value
	}
}

// Snapshot returns a deep copy of all table rows (for serial verification).
func (s *Store) Snapshot() map[string][]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string][]string, len(s.tables))
	for name, t := range s.tables {
		out[name] = append([]string{}, t.Rows...)
	}
	return out
}

// CloneWithInitial builds a fresh store with the same schema/initial data as
// s but no committed writes, used by the serial-equivalence replay.
func (s *Store) CloneInitial(initial map[string][]string, rowsPerPage map[string]int) *Store {
	fresh := New()
	for _, name := range s.TableNames() {
		rpp := rowsPerPage[name]
		if rpp == 0 {
			if t := s.Table(name); t != nil {
				rpp = t.RowsPerPage
			}
		}
		fresh.AddTable(name, rpp, initial[name])
	}
	return fresh
}
