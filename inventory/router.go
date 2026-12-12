package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Router is what the waiting room calls. It forwards each registration to
// the shard that owns the course (course index % number of shards).
type Router struct {
	shards  [][]string     // per shard (in shard-id order): replica base URLs
	leaders []atomic.Int32 // per shard: index of the replica that last answered as leader
	client  *http.Client
}

// NewRouter takes one entry per shard. An entry is one URL, or several
// replicas separated by "|" (Raft mode): "http://a:8082|http://b:8083".
func NewRouter(shards []string) *Router {
	groups := make([][]string, len(shards))
	for i, s := range shards {
		for _, u := range strings.Split(s, "|") {
			if u = strings.TrimRight(strings.TrimSpace(u), "/"); u != "" {
				groups[i] = append(groups[i], u)
			}
		}
	}
	return &Router{
		shards:  groups,
		leaders: make([]atomic.Int32, len(shards)),
		client: &http.Client{
			Timeout: 3 * time.Second, // longer than the leader's 2s commit timeout
			Transport: &http.Transport{
				// The default (2 idle connections per host) would bottleneck under load.
				MaxIdleConns:        1024,
				MaxIdleConnsPerHost: 256,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

func (rt *Router) routes(mux *http.ServeMux) {
	mux.HandleFunc("/register", rt.handleRegister)
	mux.HandleFunc("/audit", rt.handleAudit)
	mux.HandleFunc("/stats", rt.handleStats)
	mux.HandleFunc("/reset", rt.handleReset)
}

func (rt *Router) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "use POST"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body too large"})
		return
	}
	var req registerRequest
	if err := json.Unmarshal(body, &req); err != nil || req.RequestID == "" || req.CourseID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}
	idx, err := courseIndex(req.CourseID)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown course_id"})
		return
	}

	shard := idx % len(rt.shards)
	label := strconv.Itoa(shard)
	start := time.Now()
	resp, err := rt.do(shard, http.MethodPost, "/register", body)
	if err != nil {
		// No replica could take it (shard down, or mid-election). Safe to
		// retry: a request_id is never booked twice, even if one replica
		// committed it just before failing.
		routerErrors.WithLabelValues(label).Inc()
		writeJSON(w, http.StatusServiceUnavailable, registerResponse{Status: StatusRetry, RequestID: req.RequestID})
		return
	}
	defer resp.Body.Close()
	routerDuration.WithLabelValues(label).Observe(time.Since(start).Seconds())

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

// do sends a request to a shard, starting at the replica that last answered
// as leader. A replica that is unreachable or says it is not the leader is
// skipped; the router tries the others, and keeps trying for up to ~2 seconds
// so a short election is absorbed here rather than shown to the client.
func (rt *Router) do(shard int, method, path string, body []byte) (*http.Response, error) {
	replicas := rt.shards[shard]
	deadline := time.Now().Add(2 * time.Second)
	for {
		first := int(rt.leaders[shard].Load())
		for k := 0; k < len(replicas); k++ {
			i := (first + k) % len(replicas)
			req, err := http.NewRequest(method, replicas[i]+path, bytes.NewReader(body))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := rt.client.Do(req)
			if err != nil {
				continue
			}
			if resp.Header.Get(notLeaderHeader) != "" {
				resp.Body.Close()
				continue
			}
			rt.leaders[shard].Store(int32(i))
			return resp, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("shard %d: no replica accepted the request", shard)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// handleAudit combines every shard's audit into one report.
func (rt *Router) handleAudit(w http.ResponseWriter, r *http.Request) {
	combined := AuditReport{OK: true}
	for i := range rt.shards {
		var rep AuditReport
		if err := rt.getJSON(i, "/audit", &rep); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": fmt.Sprintf("shard %d: %v", i, err)})
			return
		}
		combined.Strategy = rep.Strategy
		combined.OK = combined.OK && rep.OK
		combined.OverbookedSections += rep.OverbookedSections
		combined.Courses = append(combined.Courses, rep.Courses...)
	}
	sort.Slice(combined.Courses, func(a, b int) bool {
		return combined.Courses[a].CourseID < combined.Courses[b].CourseID
	})
	writeJSON(w, http.StatusOK, combined)
}

func (rt *Router) handleStats(w http.ResponseWriter, r *http.Request) {
	all := map[string]any{}
	for i := range rt.shards {
		var s map[string]any
		if err := rt.getJSON(i, "/stats", &s); err != nil {
			all[fmt.Sprintf("shard-%d", i)] = map[string]string{"error": err.Error()}
			continue
		}
		all[fmt.Sprintf("shard-%d", i)] = s
	}
	writeJSON(w, http.StatusOK, all)
}

func (rt *Router) handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "use POST"})
		return
	}
	for i := range rt.shards {
		resp, err := rt.do(i, http.MethodPost, "/reset", nil)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": fmt.Sprintf("shard %d: %v", i, err)})
			return
		}
		resp.Body.Close()
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset all shards"})
}

func (rt *Router) getJSON(shard int, path string, v any) error {
	resp, err := rt.do(shard, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}
