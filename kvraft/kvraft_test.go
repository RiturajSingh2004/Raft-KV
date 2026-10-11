package kvraft

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"raftkv/raft"
)

func setup(n int) (*raft.Cluster, []*KVServer) { return setupWith(n, 0, 0) }

// setupWith takes the snapshot threshold in bytes (0 = off) and a message-loss rate.
func setupWith(n, snapBytes int, drop float64) (*raft.Cluster, []*KVServer) {
	c := raft.NewCluster(n)
	c.SetDropRate(drop)
	kvs := make([]*KVServer, n)
	for i := range kvs {
		kvs[i] = NewKVServer(c.Rafts[i], c.ApplyChs[i], snapBytes)
	}
	return c, kvs
}

func shutdown(kvs []*KVServer) {
	for _, kv := range kvs {
		kv.Kill()
	}
}

func waitLeader(c *raft.Cluster) {
	deadline := time.Now().Add(5 * time.Second)
	for c.Leader() < 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
}

func TestBasic(t *testing.T) {
	_, kvs := setup(3)
	defer shutdown(kvs)
	ck := NewClerk(kvs)
	ck.Put("k", "x")
	ck.Append("k", "y")
	if got := ck.Get("k"); got != "xy" {
		t.Fatalf("Get = %q, want %q", got, "xy")
	}
}

func TestConcurrentAppends(t *testing.T) {
	_, kvs := setup(3)
	defer shutdown(kvs)

	const clients, per = 5, 20
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ck := NewClerk(kvs)
			for j := 0; j < per; j++ {
				ck.Append("log", fmt.Sprintf("<%d-%d>", id, j))
			}
		}(i)
	}
	wg.Wait()

	got := NewClerk(kvs).Get("log")
	for i := 0; i < clients; i++ {
		for j := 0; j < per; j++ {
			if tok := fmt.Sprintf("<%d-%d>", i, j); strings.Count(got, tok) != 1 {
				t.Fatalf("token %s appears %d times, want 1", tok, strings.Count(got, tok))
			}
		}
	}
}

// Snapshots taken mid-run plus 10% message loss: duplicate detection must survive restores.
func TestConcurrentAppendsLossySnapshots(t *testing.T) {
	_, kvs := setupWith(3, 512, 0.10)
	defer shutdown(kvs)

	const clients, per = 5, 15
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ck := NewClerk(kvs)
			for j := 0; j < per; j++ {
				ck.Append("log", fmt.Sprintf("<%d-%d>", id, j))
			}
		}(i)
	}
	wg.Wait()

	got := NewClerk(kvs).Get("log")
	for i := 0; i < clients; i++ {
		for j := 0; j < per; j++ {
			if tok := fmt.Sprintf("<%d-%d>", i, j); strings.Count(got, tok) != 1 {
				t.Fatalf("token %s appears %d times, want 1", tok, strings.Count(got, tok))
			}
		}
	}
}

func TestPartitionedLeader(t *testing.T) {
	c, kvs := setup(3)
	defer shutdown(kvs)
	ck := NewClerk(kvs)
	ck.Put("k", "before")

	waitLeader(c)
	old := c.Leader()
	c.Isolate(old, true)
	ck.Put("k", "after") // served by the majority after a new election
	c.Isolate(old, false)

	if got := ck.Get("k"); got != "after" {
		t.Fatalf("Get after heal = %q, want %q", got, "after")
	}
}
