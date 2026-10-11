package rsm

import (
	"crypto/rand"
	"encoding/binary"
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	raft "6.5840/raft1"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

// Op is the command replicated through Raft. (Me, Id) identifies the Submit call.
type Op struct {
	Me  int
	Id  uint64
	Req any
}

type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type result struct {
	err rpc.Err
	rep any
}

type waiter struct {
	op Op
	ch chan result
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	maxraftstate int // snapshot when raft state exceeds this many bytes; <=0 disables
	sm           StateMachine
	waiters      map[int]waiter // log index -> Submit call waiting for it
	dead         bool
}

func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	labgob.Register(Op{})
	applyCh := make(chan raftapi.ApplyMsg)
	rsm := &RSM{me: me, maxraftstate: maxraftstate, sm: sm, waiters: map[int]waiter{}}
	rsm.rf = raft.Make(servers, me, persister, applyCh)
	go rsm.applyLoop(applyCh)
	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft { return rsm.rf }

func newId() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return binary.LittleEndian.Uint64(b[:])
}

// Submit replicates req and returns what DoOp returned for it once applied.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {
	op := Op{Me: rsm.me, Id: newId(), Req: req}
	ch := make(chan result, 1)

	// Start and waiter registration share rsm.mu, so applyLoop cannot apply this
	// index before the waiter exists. Lock order is rsm.mu -> raft.mu everywhere.
	rsm.mu.Lock()
	if rsm.dead {
		rsm.mu.Unlock()
		return rpc.ErrWrongLeader, nil
	}
	index, _, isLeader := rsm.rf.Start(op)
	if !isLeader {
		rsm.mu.Unlock()
		return rpc.ErrWrongLeader, nil
	}
	if old, ok := rsm.waiters[index]; ok { // index reused after a leader change
		old.ch <- result{err: rpc.ErrWrongLeader}
	}
	rsm.waiters[index] = waiter{op: op, ch: ch}
	rsm.mu.Unlock()

	select {
	case r := <-ch:
		return r.err, r.rep
	case <-time.After(time.Second):
		rsm.mu.Lock()
		if w, ok := rsm.waiters[index]; ok && w.ch == ch { // never delete another call's waiter
			delete(rsm.waiters, index)
		}
		rsm.mu.Unlock()
		return rpc.ErrWrongLeader, nil
	}
}

// applyLoop ends when Raft is killed and closes applyCh.
func (rsm *RSM) applyLoop(applyCh chan raftapi.ApplyMsg) {
	for msg := range applyCh {
		rsm.mu.Lock()
		switch {
		case msg.SnapshotValid:
			rsm.sm.Restore(msg.Snapshot)
		case msg.CommandValid:
			if op, ok := msg.Command.(Op); ok { // nil = leader no-op
				rep := rsm.sm.DoOp(op.Req)
				if w, ok := rsm.waiters[msg.CommandIndex]; ok {
					delete(rsm.waiters, msg.CommandIndex)
					if w.op.Me == op.Me && w.op.Id == op.Id {
						w.ch <- result{err: rpc.OK, rep: rep}
					} else {
						w.ch <- result{err: rpc.ErrWrongLeader} // our entry was replaced
					}
				}
			}
			if rsm.maxraftstate > 0 && rsm.rf.PersistBytes() >= rsm.maxraftstate {
				rsm.rf.Snapshot(msg.CommandIndex, rsm.sm.Snapshot())
			}
		}
		rsm.mu.Unlock()
	}
	rsm.mu.Lock()
	rsm.dead = true
	for i, w := range rsm.waiters {
		w.ch <- result{err: rpc.ErrWrongLeader}
		delete(rsm.waiters, i)
	}
	rsm.mu.Unlock()
}
