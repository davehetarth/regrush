// probe sends a steady stream of registrations to the router and reports
// what a client sees, in particular the longest stretch with no successful
// answer. Use it to measure unavailability while you kill a Raft leader.
//
//	go run ./probe -url=http://localhost:8081 -duration=30s -out=run1.csv
package main

import (
	"bytes"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

type sample struct {
	done    time.Time
	latency time.Duration
	ok      bool
	note    string
}

func main() {
	url := flag.String("url", "http://localhost:8081", "router base URL")
	duration := flag.Duration("duration", 30*time.Second, "how long to run")
	workers := flag.Int("workers", 8, "concurrent clients")
	interval := flag.Duration("interval", 5*time.Millisecond, "pause between requests per worker")
	courses := flag.Int("courses", 10, "spread requests over C000..C(n-1)")
	out := flag.String("out", "", "optional CSV of every request")
	flag.Parse()

	client := &http.Client{Timeout: 5 * time.Second}
	start := time.Now()
	end := start.Add(*duration)

	var mu sync.Mutex
	var samples []sample
	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; time.Now().Before(end); i++ {
				body := fmt.Sprintf(`{"request_id":"p%d-%d-%d","student_id":"s%d","course_id":"C%03d","arrival_ts":%d}`,
					start.UnixNano(), w, i, w, (w+i)%*courses, time.Now().UnixMilli())
				t0 := time.Now()
				resp, err := client.Post(*url+"/register", "application/json", bytes.NewBufferString(body))
				s := sample{done: time.Now()}
				s.latency = s.done.Sub(t0)
				if err != nil {
					s.note = "error"
				} else {
					buf := new(bytes.Buffer)
					buf.ReadFrom(resp.Body)
					resp.Body.Close()
					s.ok = resp.StatusCode == 200 && !bytes.Contains(buf.Bytes(), []byte(`"RETRY"`))
					s.note = fmt.Sprintf("http%d", resp.StatusCode)
					if !s.ok && resp.StatusCode == 200 {
						s.note = "RETRY"
					}
				}
				mu.Lock()
				samples = append(samples, s)
				mu.Unlock()
				time.Sleep(*interval)
			}
		}(w)
	}
	wg.Wait()

	sort.Slice(samples, func(i, j int) bool { return samples[i].done.Before(samples[j].done) })

	var okN, failN int
	var lastOK time.Time
	var worstGap time.Duration
	var worstStart time.Time
	var lats []time.Duration
	for _, s := range samples {
		if s.ok {
			okN++
			lats = append(lats, s.latency)
			if !lastOK.IsZero() && s.done.Sub(lastOK) > worstGap {
				worstGap, worstStart = s.done.Sub(lastOK), lastOK
			}
			lastOK = s.done
		} else {
			failN++
		}
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pct := func(p float64) time.Duration {
		if len(lats) == 0 {
			return 0
		}
		return lats[int(float64(len(lats)-1)*p)]
	}

	fmt.Printf("requests: %d  ok: %d  failed: %d\n", len(samples), okN, failN)
	fmt.Printf("latency (ok): p50=%v p95=%v p99=%v max=%v\n", pct(.5), pct(.95), pct(.99), pct(1))
	fmt.Printf("longest gap with no successful answer: %v (started %.3fs after probe start, at %s)\n",
		worstGap.Round(time.Millisecond), worstStart.Sub(start).Seconds(), worstStart.Format("15:04:05.000"))

	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		fmt.Fprintln(f, "t_unix_ms,t_rel_s,latency_ms,ok,note")
		for _, s := range samples {
			fmt.Fprintf(f, "%d,%.3f,%.2f,%t,%s\n", s.done.UnixMilli(), s.done.Sub(start).Seconds(),
				float64(s.latency.Microseconds())/1000, s.ok, s.note)
		}
	}
}
