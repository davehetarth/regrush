// Command loadgen is a small open-loop load generator for smoke-testing the
// waiting room: Poisson arrivals at a fixed rate, Zipf course popularity, each
// student calling POST /join?wait=1. The team's experiments use the Locust
// harness; this tool is only for quick local checks.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"time"
)

func main() {
	target := flag.String("target", "http://localhost:8080", "waiting-room (or load balancer) URL")
	rps := flag.Float64("rps", 100, "mean arrivals per second (open loop)")
	duration := flag.Duration("duration", 20*time.Second, "how long to send arrivals")
	courses := flag.Int("courses", 100, "number of courses C000..")
	zipfS := flag.Float64("zipf", 1.2, "Zipf exponent for course popularity (>1)")
	flag.Parse()

	client := &http.Client{
		Timeout:   2 * time.Minute,
		Transport: &http.Transport{MaxIdleConns: 10000, MaxIdleConnsPerHost: 10000},
	}
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	zipf := rand.NewZipf(rng, *zipfS, 1, uint64(*courses-1))

	var (
		mu     sync.Mutex
		states = map[string]int{}
		lat    []float64
		wg     sync.WaitGroup
	)
	start := time.Now()
	next := start
	sent := 0
	for time.Since(start) < *duration {
		next = next.Add(time.Duration(rng.ExpFloat64() / *rps * float64(time.Second)))
		time.Sleep(time.Until(next))
		sent++
		body, _ := json.Marshal(map[string]string{
			"student_id": fmt.Sprintf("S%07d", sent),
			"course_id":  fmt.Sprintf("C%03d", zipf.Uint64()),
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			t0 := time.Now()
			state := "HTTP_ERROR"
			resp, err := client.Post(*target+"/join?wait=1", "application/json", bytes.NewReader(body))
			if err == nil {
				var r struct {
					State string `json:"state"`
				}
				if json.NewDecoder(resp.Body).Decode(&r) == nil && r.State != "" {
					state = r.State
				}
				resp.Body.Close()
			}
			mu.Lock()
			states[state]++
			lat = append(lat, time.Since(t0).Seconds()*1000)
			mu.Unlock()
		}()
	}
	fmt.Printf("sent %d arrivals in %s (%.1f/s); waiting for answers...\n",
		sent, time.Since(start).Round(time.Millisecond), float64(sent)/time.Since(start).Seconds())
	wg.Wait()

	sort.Float64s(lat)
	pct := func(p float64) float64 {
		if len(lat) == 0 {
			return 0
		}
		return lat[min(len(lat)-1, int(p*float64(len(lat))))]
	}
	fmt.Printf("results: %v\n", states)
	fmt.Printf("client latency ms: p50=%.1f p95=%.1f p99=%.1f max=%.1f\n", pct(0.50), pct(0.95), pct(0.99), pct(1))
}
