package kvraft

import (
	"math/rand"
	"time"
)

// Clerk talks to the KV cluster. It retries until an operation succeeds.
// Retries reuse the same (ClientId, Seq), so the server applies each write once.
type Clerk struct {
	servers  []*KVServer
	clientId int64
	seq      int64
	leader   int
}

func NewClerk(servers []*KVServer) *Clerk {
	return &Clerk{servers: servers, clientId: rand.Int63()}
}

func (ck *Clerk) Get(key string) string {
	return ck.command(Op{Kind: "Get", Key: key})
}

func (ck *Clerk) Put(key, value string) {
	ck.command(Op{Kind: "Put", Key: key, Value: value})
}

func (ck *Clerk) Append(key, value string) {
	ck.command(Op{Kind: "Append", Key: key, Value: value})
}

func (ck *Clerk) command(op Op) string {
	ck.seq++
	op.ClientId, op.Seq = ck.clientId, ck.seq
	for {
		err, value := ck.servers[ck.leader].Execute(op)
		if err == OK {
			return value
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)
		if err == ErrWrongLeader {
			time.Sleep(time.Millisecond)
		}
	}
}
