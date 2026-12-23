package sim

import (
	"flag"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var (
	flagSeeds = flag.Int("sim.seeds", 200, "number of seeds TestSweep runs")
	flagStart = flag.Uint64("sim.start", 1, "first seed TestSweep runs")
	flagSeed  = flag.Uint64("sim.seed", 0, "seed TestSeed replays with a full trace")
)

const (
	maxReportedFailures = 3
	traceTail           = 40
)

// TestSweep runs many seeds. A failing seed is run again with tracing, which
// also confirms that it reproduces.
func TestSweep(t *testing.T) {
	begin := time.Now()
	var (
		next     atomic.Uint64
		failures atomic.Int64
		mu       sync.Mutex
		total    Stats
		wg       sync.WaitGroup
	)
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			var local Stats
			for failures.Load() < maxReportedFailures {
				i := next.Add(1) - 1
				if i >= uint64(*flagSeeds) {
					break
				}
				seed := *flagStart + i
				stats, err := Run(seed, nil)
				local.add(stats)
				if err != nil && failures.Add(1) <= maxReportedFailures {
					t.Error(report(seed, err))
				}
			}
			mu.Lock()
			defer mu.Unlock()
			total.add(local)
		})
	}
	wg.Wait()
	ran := min(next.Load(), uint64(*flagSeeds))
	t.Logf("%d seeds from %d in %v: %+v", ran, *flagStart, time.Since(begin).Round(time.Millisecond), total)
}

func report(seed uint64, err error) string {
	lines, again := traced(seed)
	reproduced := "reproduced with the same error"
	// Stack traces contain addresses, so compare only the first line.
	firstLine := func(err error) string { return strings.SplitN(fmt.Sprint(err), "\n", 2)[0] }
	if firstLine(again) != firstLine(err) {
		reproduced = fmt.Sprintf("NOT REPRODUCED, the simulator is not deterministic: %v", again)
	}
	tail := lines[max(0, len(lines)-traceTail):]
	return fmt.Sprintf("seed %d failed: %v\n(%s)\nreplay with: make replay SEED=%d\n%s\nlast %d of %d events:\n%s",
		seed, err, reproduced, seed, lines[0], len(tail), len(lines), strings.Join(tail, "\n"))
}

func traced(seed uint64) ([]string, error) {
	var lines []string
	_, err := Run(seed, func(line string) { lines = append(lines, line) })
	return lines, err
}

// TestSeed replays one seed and prints everything that happened.
func TestSeed(t *testing.T) {
	if *flagSeed == 0 {
		t.Skip("no -sim.seed given")
	}
	stats, err := Run(*flagSeed, func(line string) { fmt.Println(line) })
	t.Logf("%+v", stats)
	if err != nil {
		t.Fatalf("seed %d failed: %v", *flagSeed, err)
	}
}

// TestDeterminism is what makes a printed seed worth anything.
func TestDeterminism(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		first, err1 := traced(seed)
		second, err2 := traced(seed)
		if !slices.Equal(first, second) || fmt.Sprint(err1) != fmt.Sprint(err2) {
			t.Fatalf("seed %d produced two different executions", seed)
		}
	}
}
