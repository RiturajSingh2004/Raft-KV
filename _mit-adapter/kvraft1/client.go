package kvraft

import (
	"crypto/rand"
	"encoding/binary"
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	tester "6.5840/tester1"
)

// Clerk retries until some server answers. Retries reuse (clientId, seq), so the
// replicated state machine applies each request at most once.
type Clerk struct {
	clnt    *tester.Clnt
	servers []string
	id      uint64
	seq     uint64
	leader  int
}

func MakeClerk(clnt *tester.Clnt, servers []string) kvtest.IKVClerk {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return &Clerk{clnt: clnt, servers: servers, id: binary.LittleEndian.Uint64(b[:])}
}

func (ck *Clerk) next() {
	ck.leader = (ck.leader + 1) % len(ck.servers)
	time.Sleep(time.Millisecond)
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	ck.seq++
	args := rpc.GetArgs{CommonKVCommandsAttributes: rpc.CommonKVCommandsAttributes{
		CommonClientAttributes: rpc.CommonClientAttributes{ClientId: ck.id, RequestId: ck.seq}, Key: key}}
	for {
		var reply rpc.GetReply
		if !ck.clnt.Call(ck.servers[ck.leader], "KVServer.Get", &args, &reply) || reply.Err == rpc.ErrWrongLeader {
			ck.next()
			continue
		}
		return reply.Value, reply.Version, reply.Err
	}
}

func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	ck.seq++
	args := rpc.PutArgs{CommonKVCommandsAttributes: rpc.CommonKVCommandsAttributes{
		CommonClientAttributes: rpc.CommonClientAttributes{ClientId: ck.id, RequestId: ck.seq}, Key: key},
		Value: value, Version: version}
	for {
		var reply rpc.PutReply
		if !ck.clnt.Call(ck.servers[ck.leader], "KVServer.Put", &args, &reply) || reply.Err == rpc.ErrWrongLeader {
			ck.next()
			continue
		}
		return reply.Err
	}
}
