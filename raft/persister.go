package raft

import "sync"

// Persister is an in-memory stable store for Raft state and snapshots.
// It survives Raft node crashes because the cluster keeps it alive.
type Persister struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

func NewPersister() *Persister { return &Persister{} }

func (p *Persister) Save(raftState, snapshot []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.raftState = append([]byte(nil), raftState...)
	p.snapshot = append([]byte(nil), snapshot...)
}

func (p *Persister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.raftState...)
}

func (p *Persister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.snapshot...)
}

func (p *Persister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.raftState)
}
