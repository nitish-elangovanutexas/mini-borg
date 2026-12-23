package wal

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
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

// memDir is an in-memory Dir. It fails the test if a file gets the log's name
// before its contents are durable.
type memDir struct {
	t         *testing.T
	files     map[string]*memFile
	syncs     int
	renameErr error
	syncErr   error
}

func (d *memDir) Open(name string) (File, error) {
	f := d.files[name]
	if f == nil {
		return nil, fs.ErrNotExist
	}
	f.pos = 0
	return f, nil
}

func (d *memDir) Create(name string) (File, error) {
	d.files[name] = &memFile{}
	return d.files[name], nil
}

func (d *memDir) Rename(from, to string) error {
	if d.renameErr != nil {
		return d.renameErr
	}
	if d.files[from].syncs == 0 {
		d.t.Error("renamed a file that was not synced")
	}
	d.files[to] = d.files[from]
	delete(d.files, from)
	return nil
}

func (d *memDir) Sync() error { d.syncs++; return d.syncErr }

func (d *memDir) log() *memFile { return d.files[fileName] }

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
	d := &memDir{t: t, files: map[string]*memFile{}}
	w, err := New(d)
	if err != nil {
		t.Fatal(err)
	}
	if d.syncs == 0 {
		t.Fatal("the name of the new log is not durable")
	}
	f := d.log()
	ends = []int{len(f.data)}
	for _, s := range history {
		before := f.syncs
		if err := w.Save(s.hs, s.entries); err != nil {
			t.Fatal(err)
		}
		if f.syncs != before+1 {
			t.Fatalf("%d syncs for one save", f.syncs-before)
		}
		ends = append(ends, len(f.data))
	}
	return f.data, ends
}

func reopen(t *testing.T, data []byte) (*WAL, *memDir, error) {
	d := &memDir{t: t, files: map[string]*memFile{fileName: {data: bytes.Clone(data)}}}
	w, err := New(d)
	return w, d, err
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
	for cut := ends[0]; cut <= len(data); cut++ {
		if complete+1 < len(ends) && cut >= ends[complete+1] {
			complete++
		}
		w, d, err := reopen(t, data[:cut])
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		requireState(t, w.State(), wantStates[complete])
		if len(d.log().data) != ends[complete] {
			t.Fatalf("cut at %d: file has %d bytes after recovery, want %d", cut, len(d.log().data), ends[complete])
		}

		hs := raft.HardState{Term: 9, Vote: 3}
		if err := w.Save(&hs, nil); err != nil {
			t.Fatal(err)
		}
		w, _, err = reopen(t, d.log().data)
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
		w, _, err := reopen(t, damaged)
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
	w, _, err := reopen(t, append(bytes.Clone(data), make([]byte, 4096)...))
	if err != nil {
		t.Fatal(err)
	}
	requireState(t, w.State(), wantStates[len(history)])
}

func TestMissingFrameIsCorruption(t *testing.T) {
	data, ends := writeHistory(t)
	spliced := append(bytes.Clone(data[:ends[1]]), data[ends[2]:]...)
	if _, _, err := reopen(t, spliced); !errors.Is(err, ErrCorrupt) {
		t.Errorf("err = %v, want ErrCorrupt", err)
	}
}

// A new or compacted log gets its name only after its first frame is durable. If
// that frame is damaged, the node has lost what it promised and must not start.
func TestDamagedFirstFrameIsCorruption(t *testing.T) {
	d := &memDir{t: t, files: map[string]*memFile{}}
	w, err := New(d)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.SaveSnapshot(compacted); err != nil {
		t.Fatal(err)
	}
	data := d.log().data
	for i := range data {
		damaged := bytes.Clone(data)
		damaged[i] ^= 0x10
		if _, _, err := reopen(t, damaged); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("damage at %d: err = %v, want ErrCorrupt", i, err)
		}
		if _, _, err := reopen(t, data[:i]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cut at %d: err = %v, want ErrCorrupt", i, err)
		}
	}
}

var compacted = raft.PersistentState{
	HardState: raft.HardState{Term: 5, Vote: 2},
	Snapshot:  raft.Snapshot{ID: raft.EntryID{Index: 7, Term: 4}, Data: []byte("state")},
	Entries:   []raft.Entry{entry(8, 5, "h")},
}

func TestSnapshotReplacesLog(t *testing.T) {
	data, _ := writeHistory(t)
	w, d, err := reopen(t, data)
	if err != nil {
		t.Fatal(err)
	}
	d.files[tempName] = &memFile{data: []byte("left behind by a crash")}
	if err := w.SaveSnapshot(compacted); err != nil {
		t.Fatal(err)
	}
	if err := w.Save(nil, []raft.Entry{entry(9, 5, "i")}); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.files[tempName]; ok {
		t.Error("the temporary file is still there")
	}
	w, _, err = reopen(t, d.log().data)
	if err != nil {
		t.Fatal(err)
	}
	want := compacted
	want.Entries = []raft.Entry{entry(8, 5, "h"), entry(9, 5, "i")}
	requireState(t, w.State(), want)
}

func TestFailedSnapshotIsSticky(t *testing.T) {
	boom := errors.New("boom")
	for name, breakIt := range map[string]func(*memDir){
		"rename": func(d *memDir) { d.renameErr = boom },
		"sync":   func(d *memDir) { d.syncErr = boom },
	} {
		w, d, err := reopen(t, appendFrame(nil, 0, &raft.HardState{Term: 1}, nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		breakIt(d)
		if err := w.SaveSnapshot(compacted); !errors.Is(err, boom) {
			t.Errorf("%s: err = %v, want boom", name, err)
		}
		d.renameErr, d.syncErr = nil, nil
		if err := w.Save(&raft.HardState{Term: 9}, nil); !errors.Is(err, boom) {
			t.Errorf("%s: Save succeeded after a failure (err = %v)", name, err)
		}
	}
}

func TestFailureIsSticky(t *testing.T) {
	boom := errors.New("boom")
	for name, breakIt := range map[string]func(*memFile){
		"write": func(f *memFile) { f.writeErr = boom },
		"sync":  func(f *memFile) { f.syncErr = boom },
	} {
		w, d, err := reopen(t, appendFrame(nil, 0, &raft.HardState{}, nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		f := d.log()
		breakIt(f)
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
	frame := appendFrame(nil, 0, &raft.HardState{Term: 1, Vote: 2}, nil, []raft.Entry{entry(1, 1, "x")})
	f.Add(frame)
	f.Add(appendFrame(bytes.Clone(frame), 1, nil, nil, []raft.Entry{entry(1, 2, "y")}))
	f.Add(appendFrame(bytes.Clone(frame), 1, nil, &compacted.Snapshot, compacted.Entries))
	f.Add(frame[:len(frame)-1])
	f.Fuzz(func(t *testing.T, data []byte) {
		w, d, err := reopen(t, data)
		if err != nil {
			return
		}
		again, _, err := reopen(t, d.log().data)
		if err != nil {
			t.Fatalf("repaired file does not open: %v", err)
		}
		requireState(t, again.State(), w.State())
	})
}
