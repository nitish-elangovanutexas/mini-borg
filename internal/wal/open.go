package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// Open opens the log in dir, creating both if needed. The directory is locked, so
// a second process cannot run the same node on the same data.
func Open(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	// The log is replaced by renaming, so the lock needs a file of its own.
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	w, err := openLocked(dir, lock)
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	w.lock = lock
	return w, nil
}

func openLocked(dir string, lock *os.File) (*WAL, error) {
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("wal: %s is in use by another process: %w", dir, err)
	}
	// The parent is synced because dir itself may have just been created.
	if err := syncDir(filepath.Dir(dir)); err != nil {
		return nil, fmt.Errorf("wal: sync directory: %w", err)
	}
	return New(osDir(dir))
}

// osDir implements Dir on a real directory.
type osDir string

func (d osDir) Open(name string) (File, error) {
	return os.OpenFile(filepath.Join(string(d), name), os.O_RDWR|os.O_APPEND, 0)
}

func (d osDir) Create(name string) (File, error) {
	return os.OpenFile(filepath.Join(string(d), name), os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_TRUNC, 0o644)
}

func (d osDir) Rename(from, to string) error {
	return os.Rename(filepath.Join(string(d), from), filepath.Join(string(d), to))
}

func (d osDir) Sync() error { return syncDir(string(d)) }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
