package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Raft mode: the replicas of one shard form a Raft group. Every register or
// reset is a log entry; once a majority has stored it, every replica applies
// it to its own Inventory in the same order, so all replicas hold the same
// seats. Raft mode always uses the lock strategy: the apply loop is serial,
// so the answer is SUCCESS or FULL and never RETRY, which keeps apply
// deterministic.

const notLeaderHeader = "X-Not-Leader"

type command struct {
	Type      string `json:"type"` // "register" | "reset"
	CourseID  string `json:"course_id,omitempty"`
	RequestID string `json:"request_id,omitempty"`
}

// --- state machine ---------------------------------------------------------

// FSM wraps an Inventory so Raft can drive it.
type FSM struct{ inv *Inventory }

func (f *FSM) Apply(l *raft.Log) any {
	var c command
	if err := json.Unmarshal(l.Data, &c); err != nil {
		return err
	}
	switch c.Type {
	case "reset":
		f.inv.Reset()
		return StatusSuccess
	case "register":
		st, err := f.inv.Register(c.CourseID, c.RequestID)
		if err != nil {
			return err
		}
		return st
	}
	return fmt.Errorf("unknown command %q", c.Type)
}

type courseSnap struct {
	Remaining int               `json:"remaining"`
	Confirmed int64             `json:"confirmed"`
	Seen      map[string]Status `json:"seen"`
}

type fsmSnapshot struct{ Courses map[string]courseSnap }

// Snapshot copies the state now; Raft writes it out later, concurrently with Apply.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	snap := fsmSnapshot{Courses: map[string]courseSnap{}}
	for _, c := range f.inv.order {
		cs := courseSnap{Confirmed: c.confirmed.Load(), Seen: map[string]Status{}}
		c.mu.Lock()
		cs.Remaining = c.remaining
		c.seen.Range(func(k, v any) bool {
			r := v.(*result)
			select {
			case <-r.done:
				cs.Seen[k.(string)] = r.status
			default:
			}
			return true
		})
		c.mu.Unlock()
		snap.Courses[c.ID] = cs
	}
	return &snap, nil
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}
func (s *fsmSnapshot) Release() {}

func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var snap fsmSnapshot
	if err := json.NewDecoder(rc).Decode(&snap); err != nil {
		return err
	}
	for id, cs := range snap.Courses {
		c, ok := f.inv.courses[id]
		if !ok {
			continue
		}
		c.mu.Lock()
		c.remaining = cs.Remaining
		c.mu.Unlock()
		c.confirmed.Store(cs.Confirmed)
		c.seen.Range(func(k, _ any) bool { c.seen.Delete(k); return true })
		for rid, st := range cs.Seen {
			r := &result{done: make(chan struct{}), status: st}
			close(r.done)
			c.seen.Store(rid, r)
		}
	}
	return nil
}

// --- node ------------------------------------------------------------------

type raftNode struct {
	id   string
	raft *raft.Raft
	inv  *Inventory
}

var (
	raftIsLeader = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "regrush_raft_is_leader",
		Help: "1 if this node is currently the Raft leader.",
	})
	raftLeaderChanges = promauto.NewCounter(prometheus.CounterOpts{
		Name: "regrush_raft_leader_changes_total",
		Help: "Leader changes observed by this node.",
	})
	raftApplyDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "regrush_raft_commit_duration_seconds",
		Help:    "Time for the leader to replicate and apply one registration.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
	})
)

// parsePeers reads "a=host:port,b=host:port,c=host:port".
func parsePeers(s string) ([]raft.Server, error) {
	var out []raft.Server
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		id, addr, ok := strings.Cut(p, "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", p)
		}
		out = append(out, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(addr)})
	}
	if len(out) == 0 {
		return nil, errors.New("raft needs -raft-peers")
	}
	return out, nil
}

// startRaft runs this process as one replica. Logs and snapshots are kept in
// memory: a killed node rejoins empty and is caught up by the leader.
func startRaft(inv *Inventory, id, bindAddr string, peers []raft.Server, timeout time.Duration) (*raftNode, error) {
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(id)
	cfg.HeartbeatTimeout = timeout
	cfg.ElectionTimeout = timeout
	cfg.LeaderLeaseTimeout = timeout / 2
	cfg.CommitTimeout = 20 * time.Millisecond

	transport, err := raft.NewTCPTransport(bindAddr, nil, 3, 5*time.Second, os.Stderr)
	if err != nil {
		return nil, err
	}
	store := raft.NewInmemStore()
	r, err := raft.NewRaft(cfg, &FSM{inv: inv}, store, store, raft.NewInmemSnapshotStore(), transport)
	if err != nil {
		return nil, err
	}
	// Every replica bootstraps with the same member list. A node that is
	// already part of a cluster refuses, which is fine.
	if err := r.BootstrapCluster(raft.Configuration{Servers: peers}).Error(); err != nil &&
		!errors.Is(err, raft.ErrCantBootstrap) {
		return nil, err
	}

	n := &raftNode{id: id, raft: r, inv: inv}
	go n.watchLeadership()
	return n, nil
}

// watchLeadership logs and counts every leadership change. These log lines,
// with timestamps, are the election-time measurements for Experiment 3.
func (n *raftNode) watchLeadership() {
	ch := make(chan raft.Observation, 16)
	n.raft.RegisterObserver(raft.NewObserver(ch, false, func(o *raft.Observation) bool {
		_, ok := o.Data.(raft.LeaderObservation)
		return ok
	}))
	for o := range ch {
		lo := o.Data.(raft.LeaderObservation)
		raftLeaderChanges.Inc()
		if lo.LeaderID == "" {
			log.Printf("RAFT leader lost (this node: %s, term %s)", n.id, n.raft.Stats()["term"])
		} else {
			log.Printf("RAFT leader is %s at %s (this node: %s, term %s)",
				lo.LeaderID, lo.LeaderAddr, n.id, n.raft.Stats()["term"])
		}
		if n.raft.State() == raft.Leader {
			raftIsLeader.Set(1)
		} else {
			raftIsLeader.Set(0)
		}
	}
}

func (n *raftNode) isLeader() bool { return n.raft.State() == raft.Leader }

func (n *raftNode) notLeader(w http.ResponseWriter, reqID string) {
	w.Header().Set(notLeaderHeader, "1")
	_, leader := n.raft.LeaderWithID()
	w.Header().Set("X-Leader-Id", string(leader))
	writeJSON(w, http.StatusServiceUnavailable, registerResponse{Status: StatusRetry, RequestID: reqID})
}

// --- handlers --------------------------------------------------------------

func (n *raftNode) routes(mux *http.ServeMux) {
	mux.HandleFunc("/register", n.handleRegister)
	mux.HandleFunc("/reset", n.handleReset)
	// Audit and stats read this node's applied state. Only the leader answers,
	// so the router never reads a lagging follower.
	mux.HandleFunc("/audit", n.leaderOnly(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, n.inv.Audit())
	}))
	mux.HandleFunc("/stats", n.leaderOnly(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, n.inv.Stats())
	}))
	mux.HandleFunc("/raft/status", func(w http.ResponseWriter, r *http.Request) {
		addr, id := n.raft.LeaderWithID()
		writeJSON(w, http.StatusOK, map[string]any{
			"node_id":     n.id,
			"state":       n.raft.State().String(),
			"leader_id":   id,
			"leader_addr": addr,
			"term":        n.raft.Stats()["term"],
			"raft":        n.raft.Stats(),
		})
	})
}

func (n *raftNode) leaderOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !n.isLeader() {
			n.notLeader(w, "")
			return
		}
		h(w, r)
	}
}

func (n *raftNode) handleRegister(w http.ResponseWriter, r *http.Request) {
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
	if _, ok := n.inv.courses[req.CourseID]; !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown course_id for this shard"})
		return
	}
	if !n.isLeader() {
		n.notLeader(w, req.RequestID)
		return
	}

	start := time.Now()
	data, _ := json.Marshal(command{Type: "register", CourseID: req.CourseID, RequestID: req.RequestID})
	f := n.raft.Apply(data, 2*time.Second)
	if err := f.Error(); err != nil {
		// Lost leadership or no quorum. If the entry did get committed anyway,
		// the retry hits the request_id dedup and gets the same answer.
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			n.notLeader(w, req.RequestID)
			return
		}
		registerTotal.WithLabelValues("raft", string(StatusRetry)).Inc()
		writeJSON(w, http.StatusServiceUnavailable, registerResponse{Status: StatusRetry, RequestID: req.RequestID})
		return
	}
	status, ok := f.Response().(Status)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": fmt.Sprint(f.Response())})
		return
	}
	d := time.Since(start).Seconds()
	raftApplyDuration.Observe(d)
	registerDuration.WithLabelValues("raft").Observe(d)
	registerTotal.WithLabelValues("raft", string(status)).Inc()
	writeJSON(w, http.StatusOK, registerResponse{Status: status, RequestID: req.RequestID})
}

func (n *raftNode) handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "use POST"})
		return
	}
	if !n.isLeader() {
		n.notLeader(w, "")
		return
	}
	data, _ := json.Marshal(command{Type: "reset"})
	if err := n.raft.Apply(data, 5*time.Second).Error(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}
