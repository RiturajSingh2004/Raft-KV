package raft

import (
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type end struct{ e *labrpc.ClientEnd }

func (p end) RequestVote(a *RequestVoteArgs, r *RequestVoteReply) bool {
	return p.e.Call("Raft.RequestVote", a, r)
}
func (p end) AppendEntries(a *AppendEntriesArgs, r *AppendEntriesReply) bool {
	return p.e.Call("Raft.AppendEntries", a, r)
}
func (p end) InstallSnapshot(a *InstallSnapshotArgs, r *InstallSnapshotReply) bool {
	return p.e.Call("Raft.InstallSnapshot", a, r)
}

type Raft struct {
	*core
	out chan raftapi.ApplyMsg
}

func (w Raft) PersistBytes() int { return w.core.RaftStateSize() }

func init() { LeaderNoOp = false }

func Make(ends []*labrpc.ClientEnd, me int, ps *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	peers := make([]Peer, len(ends))
	for i := range ends {
		peers[i] = end{ends[i]}
	}
	in := make(chan ApplyMsg)
	rf := New(peers, me, ps, in)
	go func() {
		defer close(applyCh) // lab contract: Kill() closes applyCh; this goroutine is its only sender
		for {
			select {
			case m := <-in:
				select {
				case applyCh <- raftapi.ApplyMsg{CommandValid: m.CommandValid, Command: m.Command,
					CommandIndex: m.CommandIndex, SnapshotValid: m.SnapshotValid, Snapshot: m.Snapshot,
					SnapshotTerm: m.SnapshotTerm, SnapshotIndex: m.SnapshotIndex}:
				case <-rf.done:
					return
				}
			case <-rf.done:
				return
			}
		}
	}()
	rf.run()
	return Raft{rf, applyCh}
}
