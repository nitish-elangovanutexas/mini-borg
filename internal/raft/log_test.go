package raft

import (
	"slices"
	"testing"
)

// entriesWithTerms builds a log fragment that starts at first, one entry per term.
func entriesWithTerms(first Index, terms ...Term) []Entry {
	var out []Entry
	for i, t := range terms {
		out = append(out, Entry{Index: first + Index(i), Term: t})
	}
	return out
}

func termsOf(entries []Entry) []Term {
	var out []Term
	for _, e := range entries {
		out = append(out, e.Term)
	}
	return out
}

func mustLog(t *testing.T, base EntryID, entries []Entry) *raftLog {
	t.Helper()
	l, err := newLog(base, entries)
	if err != nil {
		t.Fatal(err)
	}
	return &l
}

// TestLogIndexing runs with and without a compacted prefix, because indexing by
// absolute position is what will allow snapshots to be added later.
func TestLogIndexing(t *testing.T) {
	for _, base := range []EntryID{{}, {Index: 100, Term: 3}} {
		l := mustLog(t, base, entriesWithTerms(base.Index+1, 4, 4, 6, 6, 6, 9))
		at := func(i Index) Index { return base.Index + i }

		if got := l.last(); got != (EntryID{at(6), 9}) {
			t.Errorf("base %v: last = %v", base, got)
		}
		for i, want := range []Term{base.Term, 4, 4, 6, 6, 6, 9} {
			if got, ok := l.term(at(Index(i))); !ok || got != want {
				t.Errorf("base %v: term(%d) = %d, %v; want %d", base, i, got, ok, want)
			}
		}
		if _, ok := l.term(at(7)); ok {
			t.Errorf("base %v: term past the end reported ok", base)
		}
		if base.Index > 0 {
			if _, ok := l.term(base.Index - 1); ok {
				t.Errorf("base %v: term of a compacted entry reported ok", base)
			}
		}
		if got := termsOf(l.slice(at(2), at(4))); !slices.Equal(got, []Term{4, 6, 6}) {
			t.Errorf("base %v: slice = %v", base, got)
		}
		if first, ok := l.firstIndexOfTerm(6); !ok || first != at(3) {
			t.Errorf("base %v: firstIndexOfTerm(6) = %d, %v", base, first, ok)
		}
		if last, ok := l.lastIndexOfTerm(6); !ok || last != at(5) {
			t.Errorf("base %v: lastIndexOfTerm(6) = %d, %v", base, last, ok)
		}
		for _, missing := range []Term{1, 5, 10} {
			if _, ok := l.firstIndexOfTerm(missing); ok {
				t.Errorf("base %v: firstIndexOfTerm(%d) found", base, missing)
			}
			if _, ok := l.lastIndexOfTerm(missing); ok {
				t.Errorf("base %v: lastIndexOfTerm(%d) found", base, missing)
			}
		}
	}
}

func TestLogAppendAt(t *testing.T) {
	tests := []struct {
		name       string
		ents       []Entry
		want       []Term
		wantStable Index
	}{
		{"extend", entriesWithTerms(4, 3), []Term{1, 1, 2, 3}, 3},
		{"already present", entriesWithTerms(2, 1), []Term{1, 1, 2}, 3},
		{"overlap then extend", entriesWithTerms(2, 1, 2, 2), []Term{1, 1, 2, 2}, 3},
		{"conflict", entriesWithTerms(2, 3), []Term{1, 3}, 1},
		{"conflict after overlap", entriesWithTerms(2, 1, 3, 3), []Term{1, 1, 3, 3}, 2},
		{"empty", nil, []Term{1, 1, 2}, 3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l := mustLog(t, EntryID{}, entriesWithTerms(1, 1, 1, 2))
			l.appendAt(tc.ents)
			if got := termsOf(l.entries); !slices.Equal(got, tc.want) {
				t.Errorf("terms = %v, want %v", got, tc.want)
			}
			if l.stable != tc.wantStable {
				t.Errorf("stable = %d, want %d", l.stable, tc.wantStable)
			}
		})
	}
}

// Slices handed to messages must survive a later truncate-and-append.
func TestLogSlicesAreNotOverwritten(t *testing.T) {
	l := mustLog(t, EntryID{}, entriesWithTerms(1, 1, 1, 1))
	inFlight := l.slice(1, 3)
	l.appendAt(entriesWithTerms(2, 5, 5))
	if got := termsOf(inFlight); !slices.Equal(got, []Term{1, 1, 1}) {
		t.Errorf("in-flight entries changed to %v", got)
	}
}

func TestLogRefusesToTruncateCommitted(t *testing.T) {
	l := mustLog(t, EntryID{}, entriesWithTerms(1, 1, 1))
	l.commit = 2
	defer func() {
		if recover() == nil {
			t.Error("truncating a committed entry did not panic")
		}
	}()
	l.appendAt(entriesWithTerms(2, 3))
}

func TestNewLogRejectsInvalidEntries(t *testing.T) {
	for name, entries := range map[string][]Entry{
		"gap":              {{Index: 1, Term: 1}, {Index: 3, Term: 1}},
		"wrong start":      {{Index: 2, Term: 1}},
		"decreasing terms": {{Index: 1, Term: 2}, {Index: 2, Term: 1}},
	} {
		if _, err := newLog(EntryID{}, entries); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
