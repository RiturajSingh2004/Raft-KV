package kvraft

import (
	"bytes"
	"encoding/gob"
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

// Op is the request replicated through the RSM layer.
type Op struct {
	Kind     string // "Get" or "Put"
	Key      string
	Value    string
	Version  rpc.Tversion
	ClientId uint64
	Seq      uint64
}

type entry struct {
	Value   string
	Version rpc.Tversion
}

type result struct {
	Err     rpc.Err
	Value   string
	Version rpc.Tversion
}

type last struct {
	Seq uint64
	Res result
}

type snapshotState struct {
	Store map[string]entry
	Last  map[uint64]last
}

type KVServer struct {
	mu    sync.Mutex
	rsm   *rsm.RSM
	store map[string]entry
	last  map[uint64]last // per client: last applied seq and its result
}

func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	labgob.Register(rsm.Op{})
	labgob.Register(Op{})
	kv := &KVServer{store: map[string]entry{}, last: map[uint64]last{}}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	return []tester.IService{kv, kv.rsm.Raft()}
}

func (kv *KVServer) Kill() {}

func (kv *KVServer) submit(op Op) result {
	err, rep := kv.rsm.Submit(op)
	if err != rpc.OK {
		return result{Err: rpc.ErrWrongLeader}
	}
	return rep.(result)
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	r := kv.submit(Op{Kind: "Get", Key: args.Key, ClientId: args.ClientId, Seq: args.RequestId})
	reply.Err, reply.Value, reply.Version = r.Err, r.Value, r.Version
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	r := kv.submit(Op{Kind: "Put", Key: args.Key, Value: args.Value, Version: args.Version,
		ClientId: args.ClientId, Seq: args.RequestId})
	reply.Err = r.Err
}

// DoOp runs in log order. A repeated (client, seq) replays the stored result.
func (kv *KVServer) DoOp(req any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	op := req.(Op)
	if l, ok := kv.last[op.ClientId]; ok && op.Seq <= l.Seq {
		if op.Seq == l.Seq {
			return l.Res
		}
		return result{Err: rpc.ErrWrongLeader} // stale: the client has moved on
	}
	r := kv.execOp(op)
	kv.last[op.ClientId] = last{Seq: op.Seq, Res: r}
	return r
}

func (kv *KVServer) execOp(op Op) result {
	e, ok := kv.store[op.Key]
	if op.Kind == "Get" {
		if !ok {
			return result{Err: rpc.ErrNoKey}
		}
		return result{Err: rpc.OK, Value: e.Value, Version: e.Version}
	}
	switch {
	case !ok && op.Version == 0:
		kv.store[op.Key] = entry{Value: op.Value, Version: 1}
		return result{Err: rpc.OK}
	case !ok:
		return result{Err: rpc.ErrNoKey}
	case e.Version == op.Version:
		kv.store[op.Key] = entry{Value: op.Value, Version: e.Version + 1}
		return result{Err: rpc.OK}
	}
	return result{Err: rpc.ErrVersion}
}

func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(snapshotState{Store: kv.store, Last: kv.last})
	return buf.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	var s snapshotState
	if len(data) == 0 || gob.NewDecoder(bytes.NewReader(data)).Decode(&s) != nil {
		return
	}
	kv.store, kv.last = s.Store, s.Last
	if kv.store == nil {
		kv.store = map[string]entry{}
	}
	if kv.last == nil {
		kv.last = map[uint64]last{}
	}
}
