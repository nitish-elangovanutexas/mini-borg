package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const fileName = "raft.wal"

// Open opens the log in dir, creating both if needed. The file is locked, so a
// second process cannot run the same node on the same data.
func Open(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(dir, fileName), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	w, err := openLocked(dir, f)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return w, nil
}

func openLocked(dir string, f *os.File) (*WAL, error) {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("wal: %s is in use by another process: %w", f.Name(), err)
	}
	// fsync on a file does not make its directory entry durable. Without this,
	// a power failure could remove a new log together with its synced contents.
	// The parent is synced too because dir itself may have just been created.
	for _, d := range []string{dir, filepath.Dir(dir)} {
		if err := syncDir(d); err != nil {
			return nil, err
		}
	}
	return New(f)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	if err := errors.Join(d.Sync(), d.Close()); err != nil {
		return fmt.Errorf("wal: sync directory: %w", err)
	}
	return nil
}
