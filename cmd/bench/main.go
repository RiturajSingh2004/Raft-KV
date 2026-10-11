package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"runtime/pprof"
	"sort"
	"strconv"
	"sync"
	"time"

	"raftkv/kvraft"
	"raftkv/raft"
)

func main() {
	nodes := flag.Int("nodes", 3, "raft nodes")
	clients := flag.Int("clients", 32, "concurrent closed-loop clients")
	writes := flag.Int("writes", 30, "percent of operations that are writes")
	keys := flag.Int("keys", 10000, "key space size")
	warmup := flag.Duration("warmup", 2*time.Second, "warm-up period (not measured)")
	dur := flag.Duration("duration", 10*time.Second, "measured duration")
	drop := flag.Float64("drop", 0, "message loss probability (0-1)")
	cpuprof := flag.String("cpuprofile", "", "write CPU profile to this file")
	snap := flag.Int("snapshot", 16384, "snapshot when raft state exceeds this many bytes (0 = never)")
	flag.Parse()
	if *cpuprof != "" {
		f, _ := os.Create(*cpuprof)
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}

	c := raft.NewCluster(*nodes)
	c.SetDropRate(*drop)
	kvs := make([]*kvraft.KVServer, *nodes)
	for i := range kvs {
		kvs[i] = kvraft.NewKVServer(c.Rafts[i], c.ApplyChs[i], *snap)
	}
	for c.Leader() < 0 {
		time.Sleep(10 * time.Millisecond)
	}

	measureStart := time.Now().Add(*warmup)
	end := measureStart.Add(*dur)

	var mu sync.Mutex
	var lat []time.Duration
	var wg sync.WaitGroup
	for id := 0; id < *clients; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ck := kvraft.NewClerk(kvs)
			rng := rand.New(rand.NewSource(int64(id)))
			var local []time.Duration
			for time.Now().Before(end) {
				key := strconv.Itoa(rng.Intn(*keys))
				t0 := time.Now()
				if rng.Intn(100) < *writes {
					ck.Put(key, "v")
				} else {
					ck.Get(key)
				}
				if t0.After(measureStart) {
					local = append(local, time.Since(t0))
				}
			}
			mu.Lock()
			lat = append(lat, local...)
			mu.Unlock()
		}(id)
	}
	wg.Wait()

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("nodes=%d clients=%d writes=%d%% keys=%d drop=%.2f snapshot=%dB warmup=%s duration=%s\n",
		*nodes, *clients, *writes, *keys, *drop, *snap, *warmup, *dur)
	fmt.Printf("ops=%d\n", len(lat))
	fmt.Printf("throughput: %.0f ops/s\n", float64(len(lat))/dur.Seconds())
	fmt.Printf("latency: p50 %v | p90 %v | p99 %v | p99.9 %v\n",
		pct(lat, 0.50), pct(lat, 0.90), pct(lat, 0.99), pct(lat, 0.999))
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(float64(len(sorted)-1)*p)].Round(10 * time.Microsecond)
}
