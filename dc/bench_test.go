package dc

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"
)

// Load test, not a unit test. Drives the cluster from many goroutines and
// reports throughput plus latency percentiles.
// Run with:  go test ./dc/ -run Throughput -v
func TestThroughput(t *testing.T) {
	const ops, workers = 20000, 64
	_, c := startCluster(t, 4, 3)

	run := func(name string, fn func(i int)) {
		lat := make([]time.Duration, ops)
		var wg sync.WaitGroup
		jobs := make(chan int, workers)
		start := time.Now()
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range jobs {
					t0 := time.Now()
					fn(i)
					lat[i] = time.Since(t0)
				}
			}()
		}
		for i := 0; i < ops; i++ {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
		d := time.Since(start)
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		t.Logf("%s: %d ops in %v = %.0f ops/sec | p50=%v p99=%v",
			name, ops, d.Round(time.Millisecond), float64(ops)/d.Seconds(),
			lat[ops/2].Round(time.Microsecond), lat[ops*99/100].Round(time.Microsecond))
	}

	run("writes (rf=3, quorum=2)", func(i int) { c.Put(fmt.Sprintf("k%d", i), "value") })
	run("reads                  ", func(i int) { c.Get(fmt.Sprintf("k%d", i)) })
}
