package main

// Experiment 2: seat inventory under contention.
//
// Compares pessimistic locking with optimistic concurrency (compare-and-swap).
//   -mode=exp2       runs the inventory in this process, so the measurement
//                    isolates the concurrency strategy itself.
//   -mode=exp2-http  sends the same load through the running router and shards,
//                    so it includes HTTP and network cost.
//
// Sweeps:
//   contention: 64 clients, demand spread over 100 → 20 → 5 → 1 course
//   scaling:    one hot course, 1 → 128 concurrent clients
//   fill:       one hot course with only 30 seats (in-process only)

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A client that gets RETRY resends with the same request_id, up to this many times.
const maxClientRetries = 100

type sweepPoint struct {
	Sweep    string
	Workers  int
	Hot      int // number of courses that receive traffic
	Capacity int // seats per course; 0 means "enough that the section never fills"
}

func inprocSweeps() []sweepPoint {
	var pts []sweepPoint
	for _, h := range []int{100, 20, 5, 1} {
		pts = append(pts, sweepPoint{"contention", 64, h, 0})
	}
	for _, w := range []int{1, 2, 4, 8, 16, 32, 64, 128} {
		pts = append(pts, sweepPoint{"scaling", w, 1, 0})
	}
	return append(pts, sweepPoint{"fill", 64, 1, 30})
}

func httpSweeps() []sweepPoint {
	var pts []sweepPoint
	for _, h := range []int{100, 20, 5, 1} {
		pts = append(pts, sweepPoint{"contention", 64, h, 0})
	}
	for _, w := range []int{1, 4, 16, 64} {
		pts = append(pts, sweepPoint{"scaling", w, 1, 0})
	}
	return pts
}

type loadResult struct {
	elapsed                        time.Duration
	latencies                      []time.Duration // sorted; includes client retries
	success, full, retries, errors int64
}

// runLoad sends `requests` registrations from `workers` concurrent clients,
// each to a random course among the first `hot` courses.
func runLoad(workers, requests, hot int, prefix string, send func(course, req string) (Status, error)) loadResult {
	var next, success, full, retries, errs atomic.Int64
	perWorker := make([][]time.Duration, workers)
	var wg sync.WaitGroup

	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w) + 1))
			local := make([]time.Duration, 0, requests/workers+1)
			for {
				i := next.Add(1) - 1
				if i >= int64(requests) {
					break
				}
				course := courseName(rng.Intn(hot))
				reqID := prefix + strconv.FormatInt(i, 10)
				t0 := time.Now()
				for attempt := 0; ; attempt++ {
					st, err := send(course, reqID)
					if err != nil {
						errs.Add(1)
						break
					}
					if st == StatusRetry {
						retries.Add(1)
						if attempt < maxClientRetries {
							continue
						}
						errs.Add(1)
						break
					}
					if st == StatusSuccess {
						success.Add(1)
					} else {
						full.Add(1)
					}
					break
				}
				local = append(local, time.Since(t0))
			}
			perWorker[w] = local
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	all := make([]time.Duration, 0, requests)
	for _, l := range perWorker {
		all = append(all, l...)
	}
	slices.Sort(all)
	return loadResult{elapsed, all, success.Load(), full.Load(), retries.Load(), errs.Load()}
}

func percentileMicros(sorted []time.Duration, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return float64(sorted[int(q*float64(len(sorted)-1))].Nanoseconds()) / 1000
}

type expRow struct {
	mode, sweep, strategy                   string
	workers, hot, capacity, trial, requests int
	res                                     loadResult
	conflicts                               int64
	overbooked                              int
	auditOK                                 bool
}

type csvOut struct {
	f *os.File
	w *csv.Writer
}

func newCSV(path string) (*csvOut, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := csv.NewWriter(f)
	w.Write([]string{"mode", "sweep", "strategy", "workers", "hot_courses", "capacity", "trial",
		"requests", "duration_s", "throughput_rps", "p50_us", "p95_us", "p99_us",
		"success", "full", "client_retries", "errors", "occ_conflicts", "conflicts_per_req",
		"overbooked_sections", "audit_ok"})
	w.Flush()
	return &csvOut{f, w}, w.Error()
}

func (c *csvOut) write(r expRow) error {
	secs := r.res.elapsed.Seconds()
	c.w.Write([]string{
		r.mode, r.sweep, r.strategy,
		strconv.Itoa(r.workers), strconv.Itoa(r.hot), strconv.Itoa(r.capacity), strconv.Itoa(r.trial),
		strconv.Itoa(r.requests),
		fmt.Sprintf("%.4f", secs),
		fmt.Sprintf("%.1f", float64(r.requests)/secs),
		fmt.Sprintf("%.2f", percentileMicros(r.res.latencies, 0.50)),
		fmt.Sprintf("%.2f", percentileMicros(r.res.latencies, 0.95)),
		fmt.Sprintf("%.2f", percentileMicros(r.res.latencies, 0.99)),
		strconv.FormatInt(r.res.success, 10), strconv.FormatInt(r.res.full, 10),
		strconv.FormatInt(r.res.retries, 10), strconv.FormatInt(r.res.errors, 10),
		strconv.FormatInt(r.conflicts, 10),
		fmt.Sprintf("%.4f", float64(r.conflicts)/float64(r.requests)),
		strconv.Itoa(r.overbooked), strconv.FormatBool(r.auditOK),
	})
	c.w.Flush() // keep partial results if a later trial fails
	return c.w.Error()
}

func (c *csvOut) close() error { return c.f.Close() }

func logRow(r expRow) {
	fmt.Fprintf(os.Stderr, "%-6s %-10s %-4s workers=%-3d hot=%-3d trial=%d  %9.0f req/s  p99=%8.1fµs  conflicts/req=%.3f  retries=%d  overbooked=%d\n",
		r.mode, r.sweep, r.strategy, r.workers, r.hot, r.trial,
		float64(r.requests)/r.res.elapsed.Seconds(), percentileMicros(r.res.latencies, 0.99),
		float64(r.conflicts)/float64(r.requests), r.res.retries, r.overbooked)
}

// runExp2InProcess runs every sweep for both strategies against an inventory
// in this process. A fresh inventory is created for every trial.
func runExp2InProcess(trials, requests, maxAttempts int, outPath string) error {
	out, err := newCSV(outPath)
	if err != nil {
		return err
	}
	defer out.close()
	fmt.Fprintf(os.Stderr, "Experiment 2 (in-process): %d requests per trial, %d trials, %d CPUs\n",
		requests, trials, runtime.NumCPU())

	for _, strategy := range []string{"lock", "occ"} {
		for _, p := range inprocSweeps() {
			capacity := p.Capacity
			if capacity == 0 {
				capacity = requests
			}
			for t := 1; t <= trials; t++ {
				inv, err := NewInventory(strategy, 100, capacity, maxAttempts, 0, 1)
				if err != nil {
					return err
				}
				prefix := fmt.Sprintf("%s-w%d-h%d-t%d-", p.Sweep, p.Workers, p.Hot, t)
				res := runLoad(p.Workers, requests, p.Hot, prefix, func(c, r string) (Status, error) {
					return inv.Register(c, r)
				})
				stats := inv.Stats()
				audit := inv.Audit()
				row := expRow{
					mode: "inproc", sweep: p.Sweep, strategy: strategy,
					workers: p.Workers, hot: p.Hot, capacity: capacity, trial: t, requests: requests,
					res:        res,
					conflicts:  stats["attempts"].(int64) - stats["requests"].(int64),
					overbooked: audit.OverbookedSections, auditOK: audit.OK,
				}
				if err := out.write(row); err != nil {
					return err
				}
				logRow(row)
				runtime.GC() // start each trial with a clean heap
			}
		}
	}
	fmt.Fprintf(os.Stderr, "wrote %s\n", outPath)
	return nil
}

// runExp2HTTP sends the load through a running router. The shards' strategy
// and capacity come from how they were started; run once per strategy.
func runExp2HTTP(target string, trials, requests int, outPath string) error {
	target = strings.TrimRight(target, "/")
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        2048,
			MaxIdleConnsPerHost: 1024,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	strategy, _, err := httpStats(client, target)
	if err != nil {
		return fmt.Errorf("cannot reach router at %s: %w", target, err)
	}
	if outPath == "" {
		outPath = fmt.Sprintf("results/exp2_http_%s.csv", strategy)
	}
	out, err := newCSV(outPath)
	if err != nil {
		return err
	}
	defer out.close()
	fmt.Fprintf(os.Stderr, "Experiment 2 (HTTP via %s): strategy=%s, %d requests per trial, %d trials\n",
		target, strategy, requests, trials)

	send := func(course, req string) (Status, error) {
		body := fmt.Sprintf(`{"request_id":%q,"student_id":%q,"course_id":%q}`, req, req, course)
		resp, err := client.Post(target+"/register", "application/json", strings.NewReader(body))
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		var r registerResponse
		if err := json.NewDecoder(resp.Body).Decode(&r); err != nil || r.Status == "" {
			return "", fmt.Errorf("bad response (HTTP %d)", resp.StatusCode)
		}
		return r.Status, nil
	}

	for _, p := range httpSweeps() {
		for t := 1; t <= trials; t++ {
			resp, err := client.Post(target+"/reset", "application/json", nil)
			if err != nil {
				return fmt.Errorf("reset: %w", err)
			}
			resp.Body.Close()

			prefix := fmt.Sprintf("%s-w%d-h%d-t%d-", p.Sweep, p.Workers, p.Hot, t)
			res := runLoad(p.Workers, requests, p.Hot, prefix, send)

			_, conflicts, err := httpStats(client, target)
			if err != nil {
				return err
			}
			var audit AuditReport
			if err := getJSONWith(client, target+"/audit", &audit); err != nil {
				return err
			}
			capacity := 0
			if len(audit.Courses) > 0 {
				capacity = audit.Courses[0].Capacity
			}
			row := expRow{
				mode: "http", sweep: p.Sweep, strategy: strategy,
				workers: p.Workers, hot: p.Hot, capacity: capacity, trial: t, requests: requests,
				res: res, conflicts: conflicts,
				overbooked: audit.OverbookedSections, auditOK: audit.OK,
			}
			if err := out.write(row); err != nil {
				return err
			}
			logRow(row)
		}
	}
	fmt.Fprintf(os.Stderr, "wrote %s\n", outPath)
	return nil
}

// httpStats reads the router's /stats and returns the strategy and the total
// number of failed compare-and-swap attempts across shards.
func httpStats(client *http.Client, target string) (string, int64, error) {
	var all map[string]map[string]any
	if err := getJSONWith(client, target+"/stats", &all); err != nil {
		return "", 0, err
	}
	strategy := "unknown"
	var conflicts int64
	for _, s := range all {
		if st, ok := s["strategy"].(string); ok {
			strategy = st
		}
		attempts, _ := s["attempts"].(float64)
		reqs, _ := s["requests"].(float64)
		conflicts += int64(attempts - reqs)
	}
	return strategy, conflicts, nil
}

func getJSONWith(client *http.Client, url string, v any) error {
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}
