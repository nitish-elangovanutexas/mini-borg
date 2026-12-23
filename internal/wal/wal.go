// Package wal stores Raft's durable state in a write-ahead log.
//
// The log is a single append-only file of frames. One Save is one frame, and a
// frame is fsynced before the next one is written:
//
//	frame   = magic(4) | length(4) | seq(8) | crc32c(4) | payload(length)
//	payload = record...
//	record  = 1 | term(8) | vote(8)                                   hard state
//	        | 2 | index(8) | term(8) | type(1) | length(4) | data     entry
//
// Integers are little-endian. The checksum covers length, seq and payload.
//
// An entry record replaces any stored entry at the same or a later index, so
// truncation needs no record of its own.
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
// One case is undetectable: if the final frame was durable and rotted later, it
// looks exactly like a torn write and is discarded.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// ErrCorrupt reports damage that a crash during a write cannot explain.
var ErrCorrupt = errors.New("wal: corrupt")

const (
	magic      = uint32(0x3157424d) // "MBW1"; the digit is the format version
	headerSize = 4 + 4 + 8 + 4

	recordHardState = 1
	recordEntry     = 2

	hardStateSize   = 1 + 8 + 8
	entryHeaderSize = 1 + 8 + 8 + 1 + 4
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

// WAL is an open log. It is not safe for concurrent use.
type WAL struct {
	file    File
	state   raft.PersistentState
	nextSeq uint64
	buf     []byte
	// err is the first write failure and is returned by every later Save. After
	// a failed fsync the kernel may drop the dirty pages and report success on
	// the next call, so retrying could turn lost data into acknowledged data.
	err error
}

// New recovers the log stored in f and prepares it for appending. It takes
// ownership of f.
func New(f File) (*WAL, error) {
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("wal: read: %w", err)
	}
	w := &WAL{file: f}
	valid, err := w.replay(data)
	if err != nil {
		return nil, err
	}
	if valid < len(data) {
		if err := f.Truncate(int64(valid)); err != nil {
			return nil, fmt.Errorf("wal: discard torn write: %w", err)
		}
		// Must be durable before the next append. Otherwise a crash could leave
		// a new frame after the remains of the old one, which reads as corruption.
		if err := f.Sync(); err != nil {
			return nil, fmt.Errorf("wal: discard torn write: %w", err)
		}
	}
	return w, nil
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
	w.buf = appendFrame(w.buf[:0], w.nextSeq, hs, entries)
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

// Close closes the file. Everything saved is already durable.
func (w *WAL) Close() error { return w.file.Close() }

func appendFrame(b []byte, seq uint64, hs *raft.HardState, entries []raft.Entry) []byte {
	le := binary.LittleEndian
	start := len(b)
	b = append(b, make([]byte, headerSize)...)
	if hs != nil {
		b = append(b, recordHardState)
		b = le.AppendUint64(b, uint64(hs.Term))
		b = le.AppendUint64(b, uint64(hs.Vote))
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
		default:
			return fmt.Errorf("unknown record type %d", p[0])
		}
	}
	return nil
}

func (w *WAL) applyEntry(e raft.Entry) error {
	first := w.state.Base.Index + 1
	next := first + raft.Index(len(w.state.Entries))
	if e.Index < first || e.Index > next {
		return fmt.Errorf("entry %d does not fit a log of [%d,%d)", e.Index, first, next)
	}
	w.state.Entries = append(w.state.Entries[:e.Index-first], e)
	return nil
}
