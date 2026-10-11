package raft

import (
	"math/rand"
	"sync"
)

// Cluster runs n Raft nodes in one process and can inject partitions,
// message loss and crashes.
type Cluster struct {
	mu         sync.Mutex
	n          int
	Rafts      []*Raft
	ApplyChs   []chan ApplyMsg
	persisters []*Persister
	links      [][]*Link
	isolated   []bool
	dropRate   float64
}

// Link is a directed channel from one node to another.
type Link struct {
	c        *Cluster
	from, to int
}

func NewCluster(n int) *Cluster {
	c := &Cluster{
		n:          n,
		Rafts:      make([]*Raft, n),
		ApplyChs:   make([]chan ApplyMsg, n),
		persisters: make([]*Persister, n),
		links:      make([][]*Link, n),
		isolated:   make([]bool, n),
	}
	for i := 0; i < n; i++ {
		c.links[i] = make([]*Link, n)
		for j := 0; j < n; j++ {
			c.links[i][j] = &Link{c: c, from: i, to: j}
		}
		c.persisters[i] = NewPersister()
		c.ApplyChs[i] = make(chan ApplyMsg, 100)
	}
	for i := 0; i < n; i++ {
		c.Rafts[i] = c.newRaft(i)
	}
	for _, rf := range c.Rafts {
		rf.run()
	}
	return c
}

func (c *Cluster) newRaft(i int) *Raft {
	peers := make([]Peer, c.n)
	for j := range peers {
		peers[j] = c.links[i][j]
	}
	return New(peers, i, c.persisters[i], c.ApplyChs[i])
}

// Restart brings a crashed node back from its persisted state.
func (c *Cluster) Restart(i int) {
	c.mu.Lock()
	c.ApplyChs[i] = make(chan ApplyMsg, 100)
	c.Rafts[i] = c.newRaft(i)
	rf := c.Rafts[i]
	c.mu.Unlock()
	rf.run()
}

func (c *Cluster) Crash(i int) { c.raft(i).Kill() }

func (c *Cluster) Shutdown() {
	for i := 0; i < c.n; i++ {
		c.raft(i).Kill()
	}
}

func (c *Cluster) Isolate(i int, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.isolated[i] = on
}

func (c *Cluster) SetDropRate(p float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropRate = p
}

// Leader returns the live leader with the highest term, or -1 if none.
func (c *Cluster) Leader() int {
	best, bestTerm := -1, -1
	for i := 0; i < c.n; i++ {
		rf := c.raft(i)
		if rf.killed() {
			continue
		}
		if term, isLeader := rf.GetState(); isLeader && term > bestTerm {
			best, bestTerm = i, term
		}
	}
	return best
}

func (c *Cluster) raft(i int) *Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Rafts[i]
}

// allowed reports whether a message from->to gets through. Caller holds c.mu.
func (c *Cluster) allowed(from, to int) bool {
	return !c.isolated[from] && !c.isolated[to] &&
		!(c.dropRate > 0 && rand.Float64() < c.dropRate)
}

// call delivers one RPC. The request and the reply each can be lost.
// The handler runs without any lock held, so nodes cannot deadlock on each other.
func (l *Link) call(handler func(dest *Raft)) bool {
	c := l.c
	c.mu.Lock()
	dest := c.Rafts[l.to]
	forward := c.allowed(l.from, l.to)
	c.mu.Unlock()
	if !forward || dest.killed() {
		return false
	}
	handler(dest)
	c.mu.Lock()
	back := c.allowed(l.to, l.from)
	c.mu.Unlock()
	return back
}

func (l *Link) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) bool {
	return l.call(func(d *Raft) { d.RequestVote(args, reply) })
}

func (l *Link) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return l.call(func(d *Raft) { d.AppendEntries(args, reply) })
}

func (l *Link) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	return l.call(func(d *Raft) { d.InstallSnapshot(args, reply) })
}
