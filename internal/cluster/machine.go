package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"sync"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// Machine makes a State usable as a node.StateMachine and safe for concurrent
// use: the node's goroutine applies while servers and the controller read.
type Machine struct {
	mu       sync.RWMutex
	state    *State
	commands uint64
	digest   [sha256.Size]byte
	changed  chan struct{}
}

// NewMachine returns a machine with an empty state.
func NewMachine() *Machine {
	return &Machine{state: newState(), changed: make(chan struct{})}
}

// Apply implements node.StateMachine. The value is a Result.
func (m *Machine) Apply(e raft.Entry) any {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commands++
	m.digest = sha256.Sum256(append(m.digest[:], e.Data...))
	close(m.changed)
	m.changed = make(chan struct{})

	c, ok := decode(e.Data)
	if !ok {
		m.state.version = uint64(e.Index)
		return Result{Err: ErrUndecodable}
	}
	return m.state.apply(uint64(e.Index), c)
}

// Read runs f on the current state. f must neither modify the state nor keep
// references to it.
func (m *Machine) Read(f func(*State)) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	f(m.state)
}

// Changed returns a channel that is closed by the next Apply. To miss nothing,
// get the channel before reading the state.
func (m *Machine) Changed() <-chan struct{} {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.changed
}

// Digest returns the number of commands applied and a hash chained over them.
// Replicas that applied the same commands in the same order agree on it.
func (m *Machine) Digest() (commands uint64, digest string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.commands, hex.EncodeToString(m.digest[:])
}
