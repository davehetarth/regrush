package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"time"
)

// Router is what the waiting room calls. It forwards each registration to
// the shard that owns the course (course index % number of shards).
type Router struct {
	shards []string // base URLs, in shard-id order
	client *http.Client
}

func NewRouter(shards []string) *Router {
	return &Router{
		shards: shards,
		client: &http.Client{
			Timeout: 2 * time.Second,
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
	resp, err := rt.client.Post(rt.shards[shard]+"/register", "application/json", bytes.NewReader(body))
	if err != nil {
		// Shard unreachable. Safe to retry: the shard never books the same
		// request_id twice, even if it processed this one before failing.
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

// handleAudit combines every shard's audit into one report.
func (rt *Router) handleAudit(w http.ResponseWriter, r *http.Request) {
	combined := AuditReport{OK: true}
	for i, base := range rt.shards {
		var rep AuditReport
		if err := rt.getJSON(base+"/audit", &rep); err != nil {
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
	for i, base := range rt.shards {
		var s map[string]any
		if err := rt.getJSON(base+"/stats", &s); err != nil {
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
	for i, base := range rt.shards {
		resp, err := rt.client.Post(base+"/reset", "application/json", nil)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": fmt.Sprintf("shard %d: %v", i, err)})
			return
		}
		resp.Body.Close()
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset all shards"})
}

func (rt *Router) getJSON(url string, v any) error {
	resp, err := rt.client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}
