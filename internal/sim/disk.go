package sim

import (
	"errors"
	"io"
	"math/rand/v2"

	"github.com/nitish-elangovanutexas/mini-borg/internal/wal"
)

var errPowerLoss = errors.New("sim: power loss")

// disk is the storage of one node. It outlives the node's crashes, but loses
// writes that were not synced.
type disk struct {
	data    []byte // what the running process sees
	durable []byte // what is guaranteed to survive a crash
	// failing is consulted before every operation; true means the power is gone.
	failing func() bool
}

func (d *disk) open() wal.File { return &diskFile{disk: d} }

// crash replaces the contents by one of the states a power loss could leave
// behind: all synced bytes, plus an arbitrary part of the unsynced ones. It
// reports whether an incomplete write was left on disk.
func (d *disk) crash(rng *rand.Rand) (torn bool) {
	if len(d.data) <= len(d.durable) {
		// Nothing was appended. An unsynced truncation may or may not have
		// reached the disk.
		if rng.IntN(2) == 0 {
			d.data = d.durable
		}
		d.durable = d.data
		return false
	}
	unsynced := append([]byte(nil), d.data[len(d.durable):]...)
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
	d.data = append(d.durable[:len(d.durable):len(d.durable)], unsynced...)
	d.durable = d.data
	return torn
}

// diskFile is one process's handle. Contents are only ever appended to or cut
// with a capacity limit, so data and durable can share memory.
type diskFile struct {
	disk *disk
	pos  int
}

func (f *diskFile) Read(p []byte) (int, error) {
	if f.pos >= len(f.disk.data) {
		return 0, io.EOF
	}
	n := copy(p, f.disk.data[f.pos:])
	f.pos += n
	return n, nil
}

func (f *diskFile) Write(p []byte) (int, error) {
	// The bytes reach the page cache even if the power fails during the call.
	f.disk.data = append(f.disk.data, p...)
	if f.disk.failing() {
		return 0, errPowerLoss
	}
	return len(p), nil
}

func (f *diskFile) Truncate(size int64) error {
	f.disk.data = f.disk.data[:size:size]
	if f.disk.failing() {
		return errPowerLoss
	}
	return nil
}

func (f *diskFile) Sync() error {
	if f.disk.failing() {
		return errPowerLoss
	}
	f.disk.durable = f.disk.data[:len(f.disk.data):len(f.disk.data)]
	return nil
}

func (f *diskFile) Close() error { return nil }
