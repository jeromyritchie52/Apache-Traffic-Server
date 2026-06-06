package main

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// CacheDir represents the cache directory.
// Instead of a single global lock, we use lock striping (sharded locks)
// to reduce lock contention during concurrent lookups.
type CacheDir struct {
	shardCount uint32
	locks      []sync.RWMutex
	buckets    map[uint64]string // Simulated directory buckets
}

func NewCacheDir(shardCount uint32) *CacheDir {
	return &CacheDir{
		shardCount: shardCount,
		locks:      make([]sync.RWMutex, shardCount),
		buckets:    make(map[uint64]string),
	}
}

func (cd *CacheDir) getShard(key uint64) uint32 {
	return uint32(key % uint64(cd.shardCount))
}

// DirProbe simulates dir_probe looking up a key.
// It uses a read lock on the specific shard to allow concurrent read-only lookups.
func (cd *CacheDir) DirProbe(key uint64) (string, bool) {
	shard := cd.getShard(key)
	cd.locks[shard].RLock()
	defer cd.locks[shard].RUnlock()

	// Simulate a small lookup delay (e.g., CPU time for directory traversal)
	// In a real system, this is very fast, but under contention it gets delayed.
	// We simulate a tiny work load.
	time.Sleep(10 * time.Microsecond)

	val, exists := cd.buckets[key]
	return val, exists
}

// DirInsert simulates inserting/updating a directory entry.
// It acquires a write lock on the specific shard.
func (cd *CacheDir) DirInsert(key uint64, val string) {
	shard := cd.getShard(key)
	cd.locks[shard].Lock()
	defer cd.locks[shard].Unlock()

	time.Sleep(20 * time.Microsecond)
	cd.buckets[key] = val
}

func main() {
	fmt.Println("Starting Cache Directory Lock Contention Optimization Simulation...")

	// Initialize Cache Directory with 256 shards (lock striping)
	cacheDir := NewCacheDir(256)

	// Seed the cache with 100,000 unique objects
	const numObjects = 100000
	for i := 0; i < numObjects; i++ {
		key := uint64(i)
		cacheDir.buckets[key] = fmt.Sprintf("value-%d", i)
	}

	// Simulation parameters
	const concurrency = 2000
	const duration = 3 * time.Second
	const targetRPS = 20000

	var totalRequests int64
	var totalLatencyNs int64
	var latencies []time.Duration
	var latenciesMu sync.Mutex

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	// We want to achieve targetRPS. With concurrency workers, each worker needs to rate limit.
	// Target RPS per worker = targetRPS / concurrency
	tickerDuration := time.Duration(int64(time.Second) * int64(concurrency) / int64(targetRPS))

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(tickerDuration)
			defer ticker.Stop()

			r := rand.New(rand.NewSource(time.Now().UnixNano()))

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					// 95% reads, 5% writes
					isWrite := r.Float64() < 0.05
					key := uint64(r.Intn(numObjects))

					start := time.Now()
					if isWrite {
						cacheDir.DirInsert(key, fmt.Sprintf("value-%d", key))
					} else {
						_, _ = cacheDir.DirProbe(key)
					}
					elapsed := time.Since(start)

					atomic.AddInt64(&totalRequests, 1)
					atomic.AddInt64(&totalLatencyNs, elapsed.Nanoseconds())

					// Sample latencies for percentile calculation (to avoid memory bloat, sample 5%)
					if r.Float64() < 0.05 {
						latenciesMu.Lock()
						latencies = append(latencies, elapsed)
						latenciesMu.Unlock()
					}
				}
			}
		}()
	}

	wg.Wait()

	reqs := atomic.LoadInt64(&totalRequests)
	if reqs == 0 {
		fmt.Println("No requests processed.")
		return
	}

	avgLatency := time.Duration(atomic.LoadInt64(&totalLatencyNs) / reqs)

	latenciesMu.Lock()
	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})
	
	var p95, p99 time.Duration
	if len(latencies) > 0 {
		p95Idx := int(float64(len(latencies)) * 0.95)
		p99Idx := int(float64(len(latencies)) * 0.99)
		if p95Idx >= len(latencies) {
			p95Idx = len(latencies) - 1
		}
		if p99Idx >= len(latencies) {
			p99Idx = len(latencies) - 1
		}
		p95 = latencies[p95Idx]
		p99 = latencies[p99Idx]
	}
	latenciesMu.Unlock()

	fmt.Printf("Simulation completed.\n")
	fmt.Printf("Total Requests: %d\n", reqs)
	fmt.Printf("Average Latency: %v\n", avgLatency)
	fmt.Printf("95th Percentile Latency: %v\n", p95)
	fmt.Printf("99th Percentile Latency: %v\n", p99)

	if p99 < 5*time.Millisecond {
		fmt.Println("Latency SLA Met: 99th percentile latency is under 5ms.")
	} else {
		fmt.Println("Latency SLA Violated: 99th percentile latency is over 5ms.")
	}
}