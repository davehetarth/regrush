package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Matches the interface agreed with the waiting room.
type registerRequest struct {
	RequestID string          `json:"request_id"`
	StudentID string          `json:"student_id"`
	CourseID  string          `json:"course_id"`
	ArrivalTS json.RawMessage `json:"arrival_ts,omitempty"` // any format; used for fairness, not here
}

type registerResponse struct {
	Status    Status `json:"status"`
	RequestID string `json:"request_id"`
}

func main() {
	mode := flag.String("mode", "inventory", "inventory (a shard) | router | exp2 | exp2-http")
	port := flag.Int("port", 8081, "port to listen on")

	// Shard flags
	strategy := flag.String("strategy", "lock", "concurrency strategy: lock | occ")
	numCourses := flag.Int("courses", 100, "total course sections across all shards (C000, C001, ...)")
	capacity := flag.Int("capacity", 30, "seats per section")
	maxAttempts := flag.Int("occ-max-attempts", 10, "OCC: compare-and-swap attempts before RETRY")
	shardID := flag.Int("shard-id", 0, "this shard's ID, from 0 to num-shards-1")
	numShards := flag.Int("num-shards", 1, "total number of shards")

	// Raft flags (replicate this shard across several nodes)
	raftID := flag.String("raft-id", "", "enable Raft: this node's ID (e.g. n0)")
	raftAddr := flag.String("raft-addr", "127.0.0.1:9082", "Raft: address for peer-to-peer traffic")
	raftPeers := flag.String("raft-peers", "", "Raft: all replicas of this shard, id=host:port,id=host:port,...")
	raftTimeout := flag.Duration("raft-timeout", 500*time.Millisecond, "Raft: heartbeat and election timeout")

	// Router flags
	shardURLs := flag.String("shard-urls", "", "router: comma-separated shards in shard-id order; a shard with Raft replicas is url|url|url")

	// Experiment 2 flags
	trials := flag.Int("trials", 3, "exp2: repetitions per configuration")
	expRequests := flag.Int("exp-requests", 0, "exp2: registrations per trial (default 100000 in-process, 20000 over HTTP)")
	target := flag.String("target", "http://localhost:8081", "exp2-http: router URL")
	outPath := flag.String("out", "", "exp2: CSV output path")
	flag.Parse()

	switch *mode {
	case "exp2":
		n, out := *expRequests, *outPath
		if n == 0 {
			n = 100000
		}
		if out == "" {
			out = "results/exp2_inproc.csv"
		}
		if err := runExp2InProcess(*trials, n, *maxAttempts, out); err != nil {
			log.Fatal(err)
		}
		return
	case "exp2-http":
		n := *expRequests
		if n == 0 {
			n = 20000
		}
		if err := runExp2HTTP(*target, *trials, n, *outPath); err != nil {
			log.Fatal(err)
		}
		return
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	switch *mode {
	case "inventory":
		st := *strategy
		if *raftID != "" {
			st = "lock"
		}
		inv, err := NewInventory(st, *numCourses, *capacity, *maxAttempts, *shardID, *numShards)
		if err != nil {
			log.Fatal(err)
		}
		if *raftID != "" {
			if *strategy != "lock" {
				log.Printf("raft mode applies writes serially; ignoring -strategy=%s and using lock", *strategy)
			}
			peers, err := parsePeers(*raftPeers)
			if err != nil {
				log.Fatal(err)
			}
			node, err := startRaft(inv, *raftID, *raftAddr, peers, *raftTimeout)
			if err != nil {
				log.Fatal(err)
			}
			node.routes(mux)
			log.Printf("shard %d/%d replica %s on :%d (raft %s, %d peers, timeout=%s, %d courses, capacity=%d)",
				*shardID, *numShards, *raftID, *port, *raftAddr, len(peers), *raftTimeout, len(inv.courses), *capacity)
			break
		}
		inventoryRoutes(mux, inv)
		log.Printf("shard %d/%d on :%d (strategy=%s, %d courses owned, capacity=%d)",
			*shardID, *numShards, *port, *strategy, len(inv.courses), *capacity)
	case "router":
		var urls []string
		for _, u := range strings.Split(*shardURLs, ",") {
			if u = strings.TrimRight(strings.TrimSpace(u), "/"); u != "" {
				urls = append(urls, u)
			}
		}
		if len(urls) == 0 {
			log.Fatal("router needs -shard-urls")
		}
		NewRouter(urls).routes(mux)
		log.Printf("router on :%d forwarding to %d shards: %v", *port, len(urls), urls)
	default:
		log.Fatalf("unknown mode %q", *mode)
	}

	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", *port), mux))
}

func inventoryRoutes(mux *http.ServeMux, inv *Inventory) {
	mux.HandleFunc("/register", registerHandler(inv))
	mux.HandleFunc("/audit", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, inv.Audit())
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, inv.Stats())
	})
	mux.HandleFunc("/reset", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "use POST"})
			return
		}
		inv.Reset()
		writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
	})
}

func registerHandler(inv *Inventory) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "use POST"})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		var req registerRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		if req.RequestID == "" || req.CourseID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request_id and course_id are required"})
			return
		}

		start := time.Now()
		status, err := inv.Register(req.CourseID, req.RequestID)
		if errors.Is(err, ErrUnknownCourse) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown course_id for this shard"})
			return
		}
		registerDuration.WithLabelValues(inv.strategy).Observe(time.Since(start).Seconds())
		registerTotal.WithLabelValues(inv.strategy, string(status)).Inc()
		writeJSON(w, http.StatusOK, registerResponse{Status: status, RequestID: req.RequestID})
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}
