package kvraft

import (
	"bytes"
	"encoding/gob"
	"sync"
	"time"

	"raftkv/raft"
)

type Err string

const (
	OK             Err = "OK"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
)

type Op struct {
	Kind     string // "Get", "Put" or "Append"
	Key      string
	Value    string
	ClientId int64
	Seq      int64
}

func init() { gob.Register(Op{}) }

type result struct {
	err   Err
	value string
}

type waiter struct {
	op Op
	ch chan result
}

type snapshotState struct {
	Store   map[string]string
	LastSeq map[int64]int64
}

type KVServer struct {
	mu           sync.Mutex
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	done         chan struct{}
	maxRaftState int // snapshot when Raft state exceeds this many bytes; 0 disables
	store        map[string]string
	lastSeq      map[int64]int64
	waiters      map[int]waiter
}

func NewKVServer(rf *raft.Raft, applyCh chan raft.ApplyMsg, maxRaftState int) *KVServer {
	kv := &KVServer{
		rf: rf, applyCh: applyCh, done: make(chan struct{}), maxRaftState: maxRaftState,
		store: map[string]string{}, lastSeq: map[int64]int64{}, waiters: map[int]waiter{},
	}
	go kv.applyLoop()
	return kv
}

func (kv *KVServer) Kill() {
	close(kv.done)
	kv.rf.Kill()
}

// Execute submits op through Raft and waits until it is applied.
func (kv *KVServer) Execute(op Op) (Err, string) {
	ch := make(chan result, 1)
	// Start and waiter registration share kv.mu, so applyLoop cannot apply this
	// index before the waiter exists. Lock order is kv.mu -> raft.mu everywhere.
	kv.mu.Lock()
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.mu.Unlock()
		return ErrWrongLeader, ""
	}
	if old, ok := kv.waiters[index]; ok { // index reused after a leader change
		old.ch <- result{err: ErrWrongLeader}
	}
	kv.waiters[index] = waiter{op: op, ch: ch}
	kv.mu.Unlock()

	select {
	case r := <-ch:
		return r.err, r.value
	case <-time.After(time.Second):
		kv.mu.Lock()
		if w, ok := kv.waiters[index]; ok && w.ch == ch { // never delete another request's waiter
			delete(kv.waiters, index)
		}
		kv.mu.Unlock()
		return ErrTimeout, ""
	}
}

func (kv *KVServer) applyLoop() {
	for {
		select {
		case <-kv.done:
			return
		case msg := <-kv.applyCh:
			kv.mu.Lock()
			switch {
			case msg.SnapshotValid:
				kv.readSnapshot(msg.Snapshot)
			case msg.CommandValid:
				if op, ok := msg.Command.(Op); ok { // nil = leader no-op
					kv.apply(msg.CommandIndex, op)
				}
				if kv.maxRaftState > 0 && kv.rf.RaftStateSize() >= kv.maxRaftState {
					kv.rf.Snapshot(msg.CommandIndex, kv.snapshot())
				}
			}
			kv.mu.Unlock()
		}
	}
}

// apply runs with kv.mu held. Writes are applied at most once per (client, seq).
func (kv *KVServer) apply(index int, op Op) {
	isDup := op.Kind != "Get" && op.Seq <= kv.lastSeq[op.ClientId]
	if !isDup {
		switch op.Kind {
		case "Put":
			kv.store[op.Key] = op.Value
		case "Append":
			kv.store[op.Key] += op.Value
		}
	}
	if op.Seq > kv.lastSeq[op.ClientId] {
		kv.lastSeq[op.ClientId] = op.Seq
	}

	value := ""
	if op.Kind == "Get" {
		value = kv.store[op.Key]
	}
	if w, ok := kv.waiters[index]; ok {
		delete(kv.waiters, index)
		res := result{err: ErrWrongLeader}
		if w.op.ClientId == op.ClientId && w.op.Seq == op.Seq {
			res = result{err: OK, value: value}
		}
		w.ch <- res
	}
}

func (kv *KVServer) snapshot() []byte {
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(snapshotState{Store: kv.store, LastSeq: kv.lastSeq})
	return buf.Bytes()
}

func (kv *KVServer) readSnapshot(data []byte) {
	var s snapshotState
	if len(data) == 0 || gob.NewDecoder(bytes.NewReader(data)).Decode(&s) != nil {
		return
	}
	kv.store, kv.lastSeq = s.Store, s.LastSeq
	if kv.store == nil {
		kv.store = map[string]string{}
	}
	if kv.lastSeq == nil {
		kv.lastSeq = map[int64]int64{}
	}
}
