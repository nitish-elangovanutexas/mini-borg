package sim

import (
	"errors"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"slices"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wal"
)

var errPowerLoss = errors.New("sim: power loss")

// disk is the directory in which one node keeps its log. It implements wal.Dir. It
// outlives the node's crashes, but loses what was not synced: file contents need
// a sync of the file, names need a sync of the directory.
type disk struct {
	names   map[string]*file // what the running process sees
	durable map[string]*file // what is guaranteed to survive a crash
	// changes are the changes of names since the last directory sync.
	changes []func(map[string]*file)
	// failing is consulted before every operation; true means the power is gone.
	failing func() bool
}

type file struct {
	data    []byte // what the running process sees
	durable []byte // what is guaranteed to survive a crash
}

func newDisk(failing func() bool) *disk {
	return &disk{names: map[string]*file{}, durable: map[string]*file{}, failing: failing}
}

func (d *disk) change(f func(map[string]*file)) error {
	f(d.names)
	d.changes = append(d.changes, f)
	if d.failing() {
		return errPowerLoss
	}
	return nil
}

func (d *disk) Open(name string) (wal.File, error) {
	if d.failing() {
		return nil, errPowerLoss
	}
	f := d.names[name]
	if f == nil {
		return nil, fs.ErrNotExist
	}
	return &handle{disk: d, file: f}, nil
}

func (d *disk) Create(name string) (wal.File, error) {
	f := &file{}
	err := d.change(func(names map[string]*file) { names[name] = f })
	return &handle{disk: d, file: f}, err
}

func (d *disk) Rename(from, to string) error {
	return d.change(func(names map[string]*file) {
		names[to] = names[from]
		delete(names, from)
	})
}

func (d *disk) Sync() error {
	if d.failing() {
		return errPowerLoss
	}
	d.durable, d.changes = maps.Clone(d.names), nil
	return nil
}

// recoverable returns what a process that started now would read from the disk.
func (d *disk) recoverable() (raft.PersistentState, error) {
	c := newDisk(func() bool { return false })
	for name, f := range d.names {
		c.names[name] = &file{data: slices.Clone(f.data)} // recovery may repair it
	}
	log, err := wal.New(c)
	if err != nil {
		return raft.PersistentState{}, err
	}
	return log.State(), nil
}

// crash replaces the contents by one of the states a power loss could leave
// behind. It reports whether an incomplete write was left on disk.
//
// Unsynced changes of names survive up to some point, in order, as on a journaling
// file system. Their files may still be missing their contents.
func (d *disk) crash(rng *rand.Rand) (torn bool) {
	for _, change := range d.changes[:rng.IntN(len(d.changes)+1)] {
		change(d.durable)
	}
	d.names, d.changes = maps.Clone(d.durable), nil
	for _, name := range slices.Sorted(maps.Keys(d.names)) {
		torn = d.names[name].crash(rng) || torn
	}
	return torn
}

// crash replaces the contents by one of the states a power loss could leave
// behind: all synced bytes, plus an arbitrary part of the unsynced ones. It
// reports whether an incomplete write was left on disk.
func (f *file) crash(rng *rand.Rand) (torn bool) {
	if len(f.data) <= len(f.durable) {
		// Nothing was appended. An unsynced truncation may or may not have
		// reached the disk.
		if rng.IntN(2) == 0 {
			f.data = f.durable
		}
		f.durable = f.data
		return false
	}
	unsynced := append([]byte(nil), f.data[len(f.durable):]...)
	switch rng.IntN(4) {
	case 0: // nothing survived
		unsynced = nil
	case 1: // everything survived although the sync never completed
	case 2: // a prefix survived
		unsynced = unsynced[:rng.IntN(len(unsynced))]
	case 3: // blocks were written out of order, leaving a hole of zeros
		from := rng.IntN(len(unsynced))
		to := from + 1 + rng.IntN(len(unsynced)-from)
		clear(unsynced[from:to])
	}
	torn = len(unsynced) > 0
	f.data = append(f.durable[:len(f.durable):len(f.durable)], unsynced...)
	f.durable = f.data
	return torn
}

// handle is one process's handle. Contents are only ever appended to or cut
// with a capacity limit, so data and durable can share memory.
type handle struct {
	disk *disk
	file *file
	pos  int
}

func (f *handle) Read(p []byte) (int, error) {
	if f.pos >= len(f.file.data) {
		return 0, io.EOF
	}
	n := copy(p, f.file.data[f.pos:])
	f.pos += n
	return n, nil
}

func (f *handle) Write(p []byte) (int, error) {
	// The bytes reach the page cache even if the power fails during the call.
	f.file.data = append(f.file.data, p...)
	if f.disk.failing() {
		return 0, errPowerLoss
	}
	return len(p), nil
}

func (f *handle) Truncate(size int64) error {
	f.file.data = f.file.data[:size:size]
	if f.disk.failing() {
		return errPowerLoss
	}
	return nil
}

func (f *handle) Sync() error {
	if f.disk.failing() {
		return errPowerLoss
	}
	f.file.durable = f.file.data[:len(f.file.data):len(f.file.data)]
	return nil
}

func (f *handle) Close() error { return nil }
