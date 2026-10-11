package raft

import (
	"testing"
	"time"
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func waitLeader(t *testing.T, c *Cluster) int {
	t.Helper()
	var l int
	waitFor(t, "leader", func() bool { l = c.Leader(); return l >= 0 })
	return l
}

func TestInitialElection(t *testing.T) {
	c := NewCluster(3)
	defer c.Shutdown()
	waitLeader(t, c)
}

// After a partition heals, the cluster must converge on one leader.
// The old leader may legitimately win again if its log is up to date,
// so we check safety (at most one leader per term) and liveness, not who leads.
func TestReElection(t *testing.T) {
	c := NewCluster(3)
	defer c.Shutdown()
	old := waitLeader(t, c)

	c.Isolate(old, true)
	waitFor(t, "new leader", func() bool { l := c.Leader(); return l >= 0 && l != old })

	c.Isolate(old, false)
	waitFor(t, "single leader after heal", func() bool {
		leaders := map[int]int{} // term -> leaders seen
		for i := 0; i < 3; i++ {
			if term, isLeader := c.raft(i).GetState(); isLeader {
				leaders[term]++
				if leaders[term] > 1 {
					t.Fatalf("two leaders in term %d", term)
				}
			}
		}
		return c.Leader() >= 0 && len(leaders) >= 1 && countLeaders(c) == 1
	})
}

func countLeaders(c *Cluster) int {
	n := 0
	for i := 0; i < 3; i++ {
		if _, isLeader := c.raft(i).GetState(); isLeader {
			n++
		}
	}
	return n
}

func TestAgreement(t *testing.T) {
	c := NewCluster(3)
	defer c.Shutdown()
	waitLeader(t, c)

	for cmd := 1; cmd <= 10; {
		l := waitLeader(t, c)
		if _, _, ok := c.raft(l).Start(cmd); ok {
			cmd++
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}

	for i := 0; i < 3; i++ {
		next := 1
		for next <= 10 {
			select {
			case m := <-c.ApplyChs[i]:
				if m.Command == nil { // leader no-op
					continue
				}
				if m.Command != next {
					t.Fatalf("node %d applied %v, want %d", i, m.Command, next)
				}
				next++
			case <-time.After(5 * time.Second):
				t.Fatalf("node %d timed out waiting for command %d", i, next)
			}
		}
	}
}

// A restarted node reloads its log from the persister and re-applies committed commands.
func TestPersistRestart(t *testing.T) {
	c := NewCluster(3)
	defer c.Shutdown()
	waitLeader(t, c)
	for cmd := 1; cmd <= 5; {
		l := waitLeader(t, c)
		if _, _, ok := c.raft(l).Start(cmd); ok {
			cmd++
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}
	// Wait until node 0 has applied all five commands, then crash it.
	seen := 0
	for seen < 5 {
		select {
		case m := <-c.ApplyChs[0]:
			if m.Command != nil {
				seen++
			}
		case <-time.After(5 * time.Second):
			t.Fatal("node 0 did not apply commands before crash")
		}
	}
	c.Crash(0)
	c.Restart(0)

	next := 1
	for next <= 5 {
		select {
		case m := <-c.ApplyChs[0]:
			if m.Command == nil {
				continue
			}
			if m.Command != next {
				t.Fatalf("after restart applied %v, want %d", m.Command, next)
			}
			next++
		case <-time.After(5 * time.Second):
			t.Fatalf("restarted node did not re-apply command %d", next)
		}
	}
}
