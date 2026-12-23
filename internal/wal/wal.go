// Package wal stores Raft's durable state in a write-ahead log.
//
// The log is a single file of frames. One Save appends one frame, and a frame is
// fsynced before the next one is written:
//
//	frame   = magic(4) | length(4) | seq(8) | crc32c(4) | payload(length)
//	payload = record...
//	record  = 1 | term(8) | vote(8)                                   hard state
//	        | 2 | index(8) | term(8) | type(1) | length(4) | data     entry
//	        | 3 | index(8) | term(8) | length(4) | data               snapshot
//
// Integers are little-endian. The checksum covers length, seq and payload.
//
// An entry record replaces any stored entry at the same or a later index, so
// truncation needs no record of its own. A snapshot record replaces all entries.
//
// SaveSnapshot shrinks the log. It writes a new file whose first frame holds the
// complete state, syncs it, and renames it over the old one. A new log is created in
// the same way. So at any moment, the file under the log's name begins with a frame
// that was completely durable before the file got that name.
//
// # Recovery
//
// Because frame n+1 is written only after frame n is durable, a crash can
// damage only the last frame, and Save had not returned for it. Nothing was
// promised to other nodes on the strength of that frame, so Open discards it.
//
// Damage followed by a valid later frame cannot come from a crash. It means that
// durable data was lost, and a node that forgets a vote or an acknowledged entry
// can break consensus, so Open fails with ErrCorrupt instead of repairing it.
//
// Damage to the first frame cannot come from a crash either, for the reason given
// above, and is refused as well. Without that rule, a rotten byte in a log that was
// just compacted would silently erase everything the node ever promised.
//
// One case is undetectable: if the final frame is not the first, was durable and
// rotted later, it looks exactly like a torn write and is discarded.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// ErrCorrupt reports damage that a crash during a write cannot explain.
var ErrCorrupt = errors.New("wal: corrupt")

const (
	magic      = uint32(0x3157424d) // "MBW1"; the digit is the format version
	headerSize = 4 + 4 + 8 + 4

	recordHardState = 1
	recordEntry     = 2
	recordSnapshot  = 3

	hardStateSize      = 1 + 8 + 8
	entryHeaderSize    = 1 + 8 + 8 + 1 + 4
	snapshotHeaderSize = 1 + 8 + 8 + 4

	fileName = "raft.wal"
	// tempName is a file that is still being written. A crash may leave it behind;
	// it is meaningless then and will be overwritten.
	tempName = "raft.wal.new"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// File is what the log needs from the operating system. Reads start at the
// beginning of the file; writes always go to its end. The simulator implements
// it to run this package on a disk that loses unsynced writes.
type File interface {
	io.Reader
	io.Writer
	io.Closer
	Truncate(size int64) error
	Sync() error
}

// Dir is the directory that holds the log. The simulator implements it, too.
type Dir interface {
	// Open opens a file. The error is fs.ErrNotExist if there is none.
	Open(name string) (File, error)
	// Create opens an empty file, replacing any old one.
	Create(name string) (File, error)
	// Rename atomically gives a file a new name, replacing any file of that name.
	Rename(from, to string) error
	// Sync makes earlier changes to the directory itself durable. Syncing a file
	// does not do that.
	Sync() error
}

// WAL is an open log. It is not safe for concurrent use.
type WAL struct {
	dir     Dir
	lock    io.Closer // nil if the directory is not locked
	file    File
	state   raft.PersistentState
	nextSeq uint64
	buf     []byte
	// err is the first write failure and is returned by every later Save. After
	// a failed fsync the kernel may drop the dirty pages and report success on
	// the next call, so retrying could turn lost data into acknowledged data.
	err error
}

// New recovers the log in dir, or creates an empty one, and prepares it for
// appending.
func New(dir Dir) (*WAL, error) {
	w := &WAL{dir: dir}
	f, err := dir.Open(fileName)
	if errors.Is(err, fs.ErrNotExist) {
		if err := w.replace(raft.PersistentState{}); err != nil {
			return nil, err
		}
		return w, nil
	}
	if err != nil {
		return nil, fmt.Errorf("wal: open: %w", err)
	}
	if err := w.recover(f); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return w, nil
}

func (w *WAL) recover(f File) error {
	// The file may have been renamed just before a process crash. Until that is
	// durable, a power failure could still bring back the previous file, together
	// with the loss of everything appended to this one.
	if err := w.dir.Sync(); err != nil {
		return fmt.Errorf("wal: sync directory: %w", err)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return fmt.Errorf("wal: read: %w", err)
	}
	valid, err := w.replay(data)
	if err != nil {
		return err
	}
	if valid == 0 {
		return fmt.Errorf("%w: the first frame is damaged", ErrCorrupt)
	}
	if valid < len(data) {
		if err := f.Truncate(int64(valid)); err != nil {
			return fmt.Errorf("wal: discard torn write: %w", err)
		}
		// Must be durable before the next append. Otherwise a crash could leave
		// a new frame after the remains of the old one, which reads as corruption.
		if err := f.Sync(); err != nil {
			return fmt.Errorf("wal: discard torn write: %w", err)
		}
	}
	w.file = f
	return nil
}

// State returns the state recovered when the log was opened.
func (w *WAL) State() raft.PersistentState { return w.state }

// Save appends the hard state (if not nil) and entries as one atomic frame. When
// it returns nil they are durable. After an error the log is unusable and the
// node must stop.
func (w *WAL) Save(hs *raft.HardState, entries []raft.Entry) error {
	if w.err != nil {
		return w.err
	}
	w.buf = appendFrame(w.buf[:0], w.nextSeq, hs, nil, entries)
	if _, err := w.file.Write(w.buf); err != nil {
		w.err = fmt.Errorf("wal: write: %w", err)
		return w.err
	}
	if err := w.file.Sync(); err != nil {
		w.err = fmt.Errorf("wal: sync: %w", err)
		return w.err
	}
	w.nextSeq++
	return nil
}

// SaveSnapshot atomically replaces the whole log by state. The same promises as for
// Save apply.
func (w *WAL) SaveSnapshot(state raft.PersistentState) error {
	if w.err != nil {
		return w.err
	}
	old := w.file
	if w.err = w.replace(state); w.err != nil {
		return w.err
	}
	// The old file has no name any more, so an error cannot affect the log.
	_ = old.Close()
	return nil
}

func (w *WAL) replace(state raft.PersistentState) error {
	f, err := w.dir.Create(tempName)
	if err != nil {
		return fmt.Errorf("wal: create: %w", err)
	}
	fail := func(what string, err error) error {
		return errors.Join(fmt.Errorf("wal: %s: %w", what, err), f.Close())
	}
	frame := appendFrame(nil, 0, &state.HardState, &state.Snapshot, state.Entries)
	if uint64(len(frame)) > math.MaxUint32 {
		return fail("write", errors.New("the snapshot is too large"))
	}
	if _, err := f.Write(frame); err != nil {
		return fail("write", err)
	}
	if err := f.Sync(); err != nil {
		return fail("sync", err)
	}
	if err := w.dir.Rename(tempName, fileName); err != nil {
		return fail("rename", err)
	}
	if err := w.dir.Sync(); err != nil {
		return fail("sync directory", err)
	}
	w.file, w.nextSeq = f, 1
	return nil
}

// Close closes the log. Everything saved is already durable.
func (w *WAL) Close() error {
	err := w.file.Close()
	if w.lock != nil {
		err = errors.Join(err, w.lock.Close())
	}
	return err
}

func appendFrame(b []byte, seq uint64, hs *raft.HardState, snapshot *raft.Snapshot, entries []raft.Entry) []byte {
	le := binary.LittleEndian
	start := len(b)
	b = append(b, make([]byte, headerSize)...)
	if hs != nil {
		b = append(b, recordHardState)
		b = le.AppendUint64(b, uint64(hs.Term))
		b = le.AppendUint64(b, uint64(hs.Vote))
	}
	if snapshot != nil && snapshot.ID.Index > 0 {
		b = append(b, recordSnapshot)
		b = le.AppendUint64(b, uint64(snapshot.ID.Index))
		b = le.AppendUint64(b, uint64(snapshot.ID.Term))
		b = le.AppendUint32(b, uint32(len(snapshot.Data)))
		b = append(b, snapshot.Data...)
	}
	for _, e := range entries {
		b = append(b, recordEntry)
		b = le.AppendUint64(b, uint64(e.Index))
		b = le.AppendUint64(b, uint64(e.Term))
		b = append(b, byte(e.Type))
		b = le.AppendUint32(b, uint32(len(e.Data)))
		b = append(b, e.Data...)
	}
	frame := b[start:]
	le.PutUint32(frame[0:], magic)
	le.PutUint32(frame[4:], uint32(len(frame)-headerSize))
	le.PutUint64(frame[8:], seq)
	le.PutUint32(frame[16:], checksum(frame))
	return b
}

// checksum covers a whole frame except the magic number and the checksum itself.
func checksum(frame []byte) uint32 {
	return crc32.Update(crc32.Checksum(frame[4:16], castagnoli), castagnoli, frame[headerSize:])
}

// parseFrame decodes the frame at the start of data.
func parseFrame(data []byte) (seq uint64, payload []byte, ok bool) {
	le := binary.LittleEndian
	if len(data) < headerSize || le.Uint32(data) != magic {
		return 0, nil, false
	}
	size := uint64(headerSize) + uint64(le.Uint32(data[4:]))
	if size > uint64(len(data)) {
		return 0, nil, false
	}
	frame := data[:size]
	if checksum(frame) != le.Uint32(frame[16:]) {
		return 0, nil, false
	}
	return le.Uint64(frame[8:]), frame[headerSize:], true
}

// replay rebuilds the state and returns the length of the valid prefix.
func (w *WAL) replay(data []byte) (int, error) {
	pos := 0
	for pos < len(data) {
		seq, payload, ok := parseFrame(data[pos:])
		if !ok {
			if at, found := findLaterFrame(data[pos:], w.nextSeq); found {
				return 0, fmt.Errorf("%w: damage at offset %d is followed by a valid frame at %d", ErrCorrupt, pos, pos+at)
			}
			return pos, nil
		}
		if seq != w.nextSeq {
			return 0, fmt.Errorf("%w: frame %d found at offset %d, want %d", ErrCorrupt, seq, pos, w.nextSeq)
		}
		if err := w.applyPayload(payload); err != nil {
			return 0, fmt.Errorf("%w: frame %d at offset %d: %v", ErrCorrupt, seq, pos, err)
		}
		w.nextSeq++
		pos += headerSize + len(payload)
	}
	return pos, nil
}

// findLaterFrame looks for a valid frame after a damaged one. It tries every
// offset, because the damaged length field cannot be trusted.
func findLaterFrame(data []byte, damaged uint64) (int, bool) {
	for i := 1; i+headerSize <= len(data); i++ {
		if seq, _, ok := parseFrame(data[i:]); ok && seq > damaged {
			return i, true
		}
	}
	return 0, false
}

func (w *WAL) applyPayload(p []byte) error {
	le := binary.LittleEndian
	for len(p) > 0 {
		switch p[0] {
		case recordHardState:
			if len(p) < hardStateSize {
				return errors.New("short hard state record")
			}
			w.state.HardState = raft.HardState{
				Term: raft.Term(le.Uint64(p[1:])),
				Vote: raft.NodeID(le.Uint64(p[9:])),
			}
			p = p[hardStateSize:]
		case recordEntry:
			if len(p) < entryHeaderSize {
				return errors.New("short entry record")
			}
			e := raft.Entry{
				Index: raft.Index(le.Uint64(p[1:])),
				Term:  raft.Term(le.Uint64(p[9:])),
				Type:  raft.EntryType(p[17]),
			}
			n := uint64(le.Uint32(p[18:]))
			p = p[entryHeaderSize:]
			if n > uint64(len(p)) {
				return errors.New("entry data exceeds its frame")
			}
			if n > 0 {
				e.Data = p[:n:n]
			}
			p = p[n:]
			if err := w.applyEntry(e); err != nil {
				return err
			}
		case recordSnapshot:
			if len(p) < snapshotHeaderSize {
				return errors.New("short snapshot record")
			}
			id := raft.EntryID{Index: raft.Index(le.Uint64(p[1:])), Term: raft.Term(le.Uint64(p[9:]))}
			n := uint64(le.Uint32(p[17:]))
			p = p[snapshotHeaderSize:]
			if n > uint64(len(p)) {
				return errors.New("snapshot exceeds its frame")
			}
			w.state.Snapshot, w.state.Entries = raft.Snapshot{ID: id, Data: p[:n:n]}, nil
			p = p[n:]
		default:
			return fmt.Errorf("unknown record type %d", p[0])
		}
	}
	return nil
}

func (w *WAL) applyEntry(e raft.Entry) error {
	first := w.state.Snapshot.ID.Index + 1
	next := first + raft.Index(len(w.state.Entries))
	if e.Index < first || e.Index > next {
		return fmt.Errorf("entry %d does not fit a log of [%d,%d)", e.Index, first, next)
	}
	w.state.Entries = append(w.state.Entries[:e.Index-first], e)
	return nil
}
