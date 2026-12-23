package wal

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// memFile is an in-memory File with injectable failures.
type memFile struct {
	data     []byte
	pos      int
	syncs    int
	writeErr error
	syncErr  error
}

func (f *memFile) Read(p []byte) (int, error) {
	if f.pos == len(f.data) {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.pos:])
	f.pos += n
	return n, nil
}

func (f *memFile) Write(p []byte) (int, error) {
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	f.data = append(f.data, p...)
	return len(p), nil
}

func (f *memFile) Truncate(n int64) error { f.data = f.data[:n]; return nil }
func (f *memFile) Sync() error            { f.syncs++; return f.syncErr }
func (f *memFile) Close() error           { return nil }

type save struct {
	hs      *raft.HardState
	entries []raft.Entry
}

func entry(i raft.Index, t raft.Term, data string) raft.Entry {
	e := raft.Entry{Index: i, Term: t}
	if data == "" {
		e.Type = raft.EntryNoop
	} else {
		e.Data = []byte(data)
	}
	return e
}

// history is a sequence of saves that includes a truncation, and wantStates[i]
// is the state after the first i of them.
var history = []save{
	{hs: &raft.HardState{Term: 1, Vote: 1}},
	{entries: []raft.Entry{entry(1, 1, ""), entry(2, 1, "a"), entry(3, 1, "b")}},
	{hs: &raft.HardState{Term: 2}, entries: []raft.Entry{entry(2, 2, "replaces a and b")}},
	{entries: []raft.Entry{entry(3, 2, "c")}},
}

var wantStates = []raft.PersistentState{
	{},
	{HardState: raft.HardState{Term: 1, Vote: 1}},
	{HardState: raft.HardState{Term: 1, Vote: 1}, Entries: []raft.Entry{entry(1, 1, ""), entry(2, 1, "a"), entry(3, 1, "b")}},
	{HardState: raft.HardState{Term: 2}, Entries: []raft.Entry{entry(1, 1, ""), entry(2, 2, "replaces a and b")}},
	{HardState: raft.HardState{Term: 2}, Entries: []raft.Entry{entry(1, 1, ""), entry(2, 2, "replaces a and b"), entry(3, 2, "c")}},
}

// writeHistory returns the file contents and the offset at which each frame ends.
func writeHistory(t *testing.T) (data []byte, ends []int) {
	t.Helper()
	f := &memFile{}
	w, err := New(f)
	if err != nil {
		t.Fatal(err)
	}
	ends = []int{0}
	for i, s := range history {
		if err := w.Save(s.hs, s.entries); err != nil {
			t.Fatal(err)
		}
		if f.syncs != i+1 {
			t.Fatalf("%d syncs after %d saves", f.syncs, i+1)
		}
		ends = append(ends, len(f.data))
	}
	return f.data, ends
}

func reopen(data []byte) (*WAL, *memFile, error) {
	f := &memFile{data: bytes.Clone(data)}
	w, err := New(f)
	return w, f, err
}

func requireState(t *testing.T, got, want raft.PersistentState) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("state = %+v\nwant    %+v", got, want)
	}
}

// Cutting the file at every byte must recover exactly the saves that completed,
// and the log must remain usable afterwards.
func TestRecoversFromTornWriteAtEveryByte(t *testing.T) {
	data, ends := writeHistory(t)
	complete := 0
	for cut := 0; cut <= len(data); cut++ {
		if complete+1 < len(ends) && cut >= ends[complete+1] {
			complete++
		}
		w, f, err := reopen(data[:cut])
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		requireState(t, w.State(), wantStates[complete])
		if len(f.data) != ends[complete] {
			t.Fatalf("cut at %d: file has %d bytes after recovery, want %d", cut, len(f.data), ends[complete])
		}

		hs := raft.HardState{Term: 9, Vote: 3}
		if err := w.Save(&hs, nil); err != nil {
			t.Fatal(err)
		}
		w, _, err = reopen(f.data)
		if err != nil {
			t.Fatalf("cut at %d: reopen after append: %v", cut, err)
		}
		want := wantStates[complete]
		want.HardState = hs
		requireState(t, w.State(), want)
	}
}

// Damage to any byte is either a torn final frame or reported as corruption. It
// is never silently accepted.
func TestDetectsDamageAtEveryByte(t *testing.T) {
	data, ends := writeHistory(t)
	lastFrame := ends[len(ends)-2]
	for i := range data {
		damaged := bytes.Clone(data)
		damaged[i] ^= 0x10
		w, _, err := reopen(damaged)
		if i < lastFrame {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("damage at %d: err = %v, want ErrCorrupt", i, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("damage at %d in the last frame: %v", i, err)
		}
		requireState(t, w.State(), wantStates[len(history)-1])
	}
}

// Some file systems extend a file before its data arrives, leaving zeros.
func TestRecoversFromZeroFilledTail(t *testing.T) {
	data, _ := writeHistory(t)
	w, _, err := reopen(append(bytes.Clone(data), make([]byte, 4096)...))
	if err != nil {
		t.Fatal(err)
	}
	requireState(t, w.State(), wantStates[len(history)])
}

func TestMissingFrameIsCorruption(t *testing.T) {
	data, ends := writeHistory(t)
	spliced := append(bytes.Clone(data[:ends[1]]), data[ends[2]:]...)
	if _, _, err := reopen(spliced); !errors.Is(err, ErrCorrupt) {
		t.Errorf("err = %v, want ErrCorrupt", err)
	}
}

func TestFailureIsSticky(t *testing.T) {
	boom := errors.New("boom")
	for name, f := range map[string]*memFile{
		"write": {writeErr: boom},
		"sync":  {syncErr: boom},
	} {
		w, err := New(f)
		if err != nil {
			t.Fatal(err)
		}
		hs := raft.HardState{Term: 1}
		if err := w.Save(&hs, nil); !errors.Is(err, boom) {
			t.Errorf("%s: err = %v, want boom", name, err)
		}
		f.writeErr, f.syncErr = nil, nil
		if err := w.Save(&hs, nil); !errors.Is(err, boom) {
			t.Errorf("%s: Save succeeded after a failure (err = %v)", name, err)
		}
	}
}

func TestOpenOnDisk(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range history {
		if err := w.Save(s.hs, s.entries); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Open(dir); err == nil {
		t.Error("a second Open of the same directory succeeded")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Leave a torn frame behind, then check that appends land after the valid
	// prefix.
	path := filepath.Join(dir, fileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(data, data[:headerSize+3]...), 0o644); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		w, err = Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		requireState(t, w.State(), wantStates[len(history)])
		hs := wantStates[len(history)].HardState
		if err := w.Save(&hs, nil); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// FuzzNew checks that recovery never panics and that whatever it accepts is
// stable: opening the repaired file again yields the same state.
func FuzzNew(f *testing.F) {
	frame := appendFrame(nil, 0, &raft.HardState{Term: 1, Vote: 2}, []raft.Entry{entry(1, 1, "x")})
	f.Add(frame)
	f.Add(appendFrame(bytes.Clone(frame), 1, nil, []raft.Entry{entry(1, 2, "y")}))
	f.Add(frame[:len(frame)-1])
	f.Fuzz(func(t *testing.T, data []byte) {
		w, file, err := reopen(data)
		if err != nil {
			return
		}
		again, _, err := reopen(file.data)
		if err != nil {
			t.Fatalf("repaired file does not open: %v", err)
		}
		requireState(t, again.State(), w.State())
	})
}
