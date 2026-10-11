package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

const heartbeatInterval = 50 * time.Millisecond

// LeaderNoOp makes a new leader append a no-op entry. Disable it when a harness
// expects the first client command at index 1 (the MIT 6.5840 tests do).
var LeaderNoOp = true

// Entry is one log record. log[0] is a sentinel holding the snapshot's last term.
type Entry struct {
	Term    int
	Command any
}

type ApplyMsg struct {
	CommandValid  bool
	Command       any
	CommandIndex  int
	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Entry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// Peer delivers RPCs to another node. A false return means the message was lost.
type Peer interface {
	RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) bool
	AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) bool
	InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool
}

type core struct {
	mu        sync.Mutex
	me        int
	peers     []Peer
	persister Store
	applyCh   chan ApplyMsg
	applyCond *sync.Cond
	done      chan struct{}
	once      sync.Once

	state             State
	currentTerm       int
	votedFor          int
	log               []Entry
	lastIncludedIndex int

	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int

	lastHeard       time.Time
	electionTimeout time.Duration
	lastBroadcast   time.Time
	pendingSnap     *ApplyMsg
}

type persistState struct {
	CurrentTerm       int
	VotedFor          int
	LastIncludedIndex int
	Log               []Entry
}

func New(peers []Peer, me int, persister Store, applyCh chan ApplyMsg) *core {
	rf := &core{
		me: me, peers: peers, persister: persister, applyCh: applyCh,
		done: make(chan struct{}), votedFor: -1, log: []Entry{{}},
		nextIndex: make([]int, len(peers)), matchIndex: make([]int, len(peers)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(persister.ReadRaftState())
	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		rf.pendingSnap = &ApplyMsg{SnapshotValid: true, Snapshot: snap,
			SnapshotIndex: rf.lastIncludedIndex, SnapshotTerm: rf.log[0].Term}
		rf.commitIndex = rf.lastIncludedIndex
		rf.lastApplied = rf.lastIncludedIndex
	}
	rf.resetElectionTimer()
	return rf
}

func (rf *core) run() {
	go rf.ticker()
	go rf.applier()
}

func (rf *core) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// Start appends a command if this node is leader. It returns immediately.
func (rf *core) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.killed() {
		return 0, rf.currentTerm, false
	}
	rf.log = append(rf.log, Entry{Term: rf.currentTerm, Command: command})
	rf.persist()
	rf.advanceCommit()
	rf.broadcast()
	return rf.lastIndex(), rf.currentTerm, true
}

// Snapshot is called by the state machine once it has applied through index.
func (rf *core) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastIncludedIndex || index > rf.lastApplied {
		return
	}
	rf.log = append([]Entry{{Term: rf.termAt(index)}}, rf.log[index-rf.lastIncludedIndex+1:]...)
	rf.lastIncludedIndex = index
	rf.persister.Save(rf.encodeState(), snapshot)
}

func (rf *core) RaftStateSize() int { return rf.persister.RaftStateSize() }

func (rf *core) Kill() {
	rf.once.Do(func() { close(rf.done) })
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *core) killed() bool {
	select {
	case <-rf.done:
		return true
	default:
		return false
	}
}

// ---- timers ----

func (rf *core) resetElectionTimer() {
	rf.lastHeard = time.Now()
	rf.electionTimeout = 150*time.Millisecond + time.Duration(rand.Int63n(150))*time.Millisecond
}

func (rf *core) ticker() {
	for !rf.killed() {
		time.Sleep(10 * time.Millisecond)
		rf.mu.Lock()
		if rf.state == Leader {
			if time.Since(rf.lastBroadcast) >= heartbeatInterval {
				rf.broadcast()
			}
		} else if time.Since(rf.lastHeard) >= rf.electionTimeout {
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// ---- elections ----

func (rf *core) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persist()
	rf.resetElectionTimer()

	term := rf.currentTerm
	votes := 1
	if votes*2 > len(rf.peers) {
		rf.becomeLeader()
		return
	}
	args := &RequestVoteArgs{Term: term, CandidateId: rf.me,
		LastLogIndex: rf.lastIndex(), LastLogTerm: rf.termAt(rf.lastIndex())}
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(i int) {
			var reply RequestVoteReply
			if !rf.peers[i].RequestVote(args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.stepDown(reply.Term)
				return
			}
			if rf.state != Candidate || rf.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes*2 > len(rf.peers) {
				rf.becomeLeader()
			}
		}(i)
	}
}

func (rf *core) becomeLeader() {
	rf.state = Leader
	for i := range rf.peers {
		rf.nextIndex[i] = rf.lastIndex() + 1 // set before the no-op so followers receive it
		rf.matchIndex[i] = 0
	}
	if LeaderNoOp {
		// No-op entry: lets the new leader commit entries from earlier terms
		// without waiting for a client command.
		rf.log = append(rf.log, Entry{Term: rf.currentTerm})
		rf.persist()
		rf.advanceCommit()
	}
	rf.broadcast()
}

// stepDown moves to follower. It adopts a higher term and clears the vote.
func (rf *core) stepDown(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist()
	}
	rf.state = Follower
}

func (rf *core) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term > rf.currentTerm {
		rf.stepDown(args.Term)
	}
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	lastTerm := rf.termAt(rf.lastIndex())
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= rf.lastIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.persist()
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
}

// ---- log replication ----

func (rf *core) broadcast() {
	rf.lastBroadcast = time.Now()
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		if rf.nextIndex[i] <= rf.lastIncludedIndex {
			args := &InstallSnapshotArgs{Term: rf.currentTerm, LeaderId: rf.me,
				LastIncludedIndex: rf.lastIncludedIndex, LastIncludedTerm: rf.log[0].Term,
				Data: rf.persister.ReadSnapshot()}
			go rf.sendSnapshot(i, args)
			continue
		}
		prev := rf.nextIndex[i] - 1
		entries := append([]Entry(nil), rf.log[prev+1-rf.lastIncludedIndex:]...)
		args := &AppendEntriesArgs{Term: rf.currentTerm, LeaderId: rf.me,
			PrevLogIndex: prev, PrevLogTerm: rf.termAt(prev),
			Entries: entries, LeaderCommit: rf.commitIndex}
		go rf.sendAppend(i, args)
	}
}

func (rf *core) sendAppend(i int, args *AppendEntriesArgs) {
	var reply AppendEntriesReply
	if !rf.peers[i].AppendEntries(args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.stepDown(reply.Term)
		return
	}
	if rf.state != Leader || args.Term != rf.currentTerm {
		return
	}
	if reply.Success {
		rf.matchIndex[i] = max(rf.matchIndex[i], args.PrevLogIndex+len(args.Entries))
		rf.nextIndex[i] = rf.matchIndex[i] + 1
		rf.advanceCommit()
	} else {
		rf.nextIndex[i] = max(1, reply.ConflictIndex)
	}
}

func (rf *core) sendSnapshot(i int, args *InstallSnapshotArgs) {
	var reply InstallSnapshotReply
	if !rf.peers[i].InstallSnapshot(args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.stepDown(reply.Term)
		return
	}
	if rf.state != Leader || args.Term != rf.currentTerm {
		return
	}
	rf.matchIndex[i] = max(rf.matchIndex[i], args.LastIncludedIndex)
	rf.nextIndex[i] = rf.matchIndex[i] + 1
}

func (rf *core) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	rf.stepDown(args.Term)
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}
	if args.PrevLogIndex > rf.lastIndex() {
		reply.ConflictIndex = rf.lastIndex() + 1
		return
	}
	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		t := rf.termAt(args.PrevLogIndex)
		i := args.PrevLogIndex
		for i > rf.lastIncludedIndex && rf.termAt(i-1) == t {
			i--
		}
		reply.ConflictIndex = i
		return
	}
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rf.lastIndex() && rf.termAt(idx) == e.Term {
			continue
		}
		rf.log = append(rf.log[:idx-rf.lastIncludedIndex], args.Entries[i:]...)
		rf.persist()
		break
	}
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries))
		rf.applyCond.Broadcast()
	}
	reply.Success = true
}

// advanceCommit (leader only) commits the highest index replicated on a majority,
// restricted to entries from the current term.
func (rf *core) advanceCommit() {
	for n := rf.lastIndex(); n > rf.commitIndex && rf.termAt(n) == rf.currentTerm; n-- {
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count*2 > len(rf.peers) {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
	}
}

// ---- snapshots ----

func (rf *core) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	rf.stepDown(args.Term)
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm
	if args.LastIncludedIndex <= rf.commitIndex {
		return
	}
	if args.LastIncludedIndex <= rf.lastIndex() && rf.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		rf.log = append([]Entry{{Term: args.LastIncludedTerm}},
			rf.log[args.LastIncludedIndex-rf.lastIncludedIndex+1:]...)
	} else {
		rf.log = []Entry{{Term: args.LastIncludedTerm}}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex
	rf.persister.Save(rf.encodeState(), args.Data)
	rf.pendingSnap = &ApplyMsg{SnapshotValid: true, Snapshot: args.Data,
		SnapshotIndex: args.LastIncludedIndex, SnapshotTerm: args.LastIncludedTerm}
	rf.applyCond.Broadcast()
}

// ---- applying committed entries ----

func (rf *core) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed() {
		var msg ApplyMsg
		if rf.pendingSnap != nil {
			msg = *rf.pendingSnap
			rf.pendingSnap = nil
		} else if rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msg = ApplyMsg{CommandValid: true,
				Command:      rf.log[rf.lastApplied-rf.lastIncludedIndex].Command,
				CommandIndex: rf.lastApplied}
		} else {
			rf.applyCond.Wait()
			continue
		}
		rf.mu.Unlock()
		select {
		case rf.applyCh <- msg:
			rf.mu.Lock()
		case <-rf.done:
			rf.mu.Lock()
			return
		}
	}
}

// ---- helpers ----

func (rf *core) lastIndex() int { return rf.lastIncludedIndex + len(rf.log) - 1 }

func (rf *core) termAt(i int) int { return rf.log[i-rf.lastIncludedIndex].Term }

func (rf *core) persist() {
	rf.persister.Save(rf.encodeState(), rf.persister.ReadSnapshot())
}

func (rf *core) encodeState() []byte {
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(persistState{rf.currentTerm, rf.votedFor, rf.lastIncludedIndex, rf.log})
	return buf.Bytes()
}

func (rf *core) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var s persistState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&s); err != nil {
		panic(err)
	}
	rf.currentTerm, rf.votedFor = s.CurrentTerm, s.VotedFor
	rf.lastIncludedIndex, rf.log = s.LastIncludedIndex, s.Log
}

type Store interface {
	Save(raftstate, snapshot []byte)
	ReadRaftState() []byte
	ReadSnapshot() []byte
	RaftStateSize() int
}
