package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"
)

type joinReq struct {
	RequestID string `json:"request_id,omitempty"` // optional: reuse it when a client retries a join
	StudentID string `json:"student_id"`
	CourseID  string `json:"course_id"`
}

type statusResp struct {
	RequestID  string  `json:"request_id"`
	State      string  `json:"state"` // WAITING | ADMITTED | SUCCESS | FULL | FAILED | REJECTED | RESET
	ArrivalSeq int64   `json:"arrival_seq,omitempty"`
	AdmitSeq   int64   `json:"admit_seq,omitempty"`
	Position   int64   `json:"estimated_position,omitempty"` // 1 = next to be admitted
	WaitMS     float64 `json:"wait_ms,omitempty"`            // arrival -> admission
	TotalMS    float64 `json:"total_ms,omitempty"`           // arrival -> final result
	Attempts   int     `json:"attempts,omitempty"`
	Node       string  `json:"node,omitempty"`
	AdmitNode  string  `json:"admit_node,omitempty"`
	Duplicate  bool    `json:"duplicate,omitempty"`
	Reason     string  `json:"reason,omitempty"`
}

// POST /join            -> 202 {state: WAITING, request_id, ...}; poll GET /status/{id}
// POST /join?wait=1     -> holds until the final result (200), or 202 WAITING after -wait-timeout
func (w *WaitingRoom) handleJoin(rw http.ResponseWriter, r *http.Request) {
	var req joinReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&req); err != nil ||
		req.StudentID == "" || req.CourseID == "" || len(req.RequestID) > 128 {
		writeJSON(rw, http.StatusBadRequest, map[string]string{"error": "body must be {student_id, course_id[, request_id]}"})
		return
	}
	if req.RequestID == "" {
		req.RequestID = newID()
	}
	wait := r.URL.Query().Get("wait")
	block := wait == "1" || wait == "true"

	var done chan string
	if block { // register before joining so a fast completion can't be missed
		done = make(chan string, 1)
		w.addWaiter(req.RequestID, done)
	}
	t := &Ticket{RequestID: req.RequestID, StudentID: req.StudentID, CourseID: req.CourseID,
		Node: w.cfg.NodeID, epoch: w.epoch.Load()}
	res, err := w.q.Join(r.Context(), t)
	if err != nil {
		if block {
			w.removeWaiter(req.RequestID, done)
		}
		writeJSON(rw, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	switch res {
	case joinFull:
		w.m.joins.WithLabelValues("rejected").Inc()
		if block {
			w.removeWaiter(req.RequestID, done)
		}
		rw.Header().Set("Retry-After", "1")
		writeJSON(rw, http.StatusServiceUnavailable, statusResp{RequestID: req.RequestID, State: "REJECTED", Reason: "waiting room full"})
		return
	case joinDuplicate:
		w.m.joins.WithLabelValues("duplicate").Inc()
		st, ok := w.status(r, req.RequestID)
		if !ok || !block || isFinal(st.State) {
			if block {
				w.removeWaiter(req.RequestID, done)
			}
			st.Duplicate = true
			writeJSON(rw, http.StatusOK, st)
			return
		}
	default:
		w.m.joins.WithLabelValues("accepted").Inc()
		if !block {
			pos := max(t.ArrivalSeq-w.store.admittedCount(r.Context()), 1)
			writeJSON(rw, http.StatusAccepted, statusResp{RequestID: t.RequestID, State: "WAITING",
				ArrivalSeq: t.ArrivalSeq, Position: pos, Node: t.Node})
			return
		}
	}

	timer := time.NewTimer(w.cfg.WaitTimeout)
	defer timer.Stop()
	select {
	case state := <-done:
		if state == "RESET" {
			writeJSON(rw, http.StatusConflict, statusResp{RequestID: req.RequestID, State: "RESET", Reason: "waiting room was reset"})
			return
		}
		st, _ := w.status(r, req.RequestID)
		writeJSON(rw, http.StatusOK, st)
	case <-timer.C:
		w.removeWaiter(req.RequestID, done)
		st, _ := w.status(r, req.RequestID)
		writeJSON(rw, http.StatusAccepted, st)
	case <-r.Context().Done():
		w.removeWaiter(req.RequestID, done)
	}
}

// GET /status/{id}
func (w *WaitingRoom) handleStatus(rw http.ResponseWriter, r *http.Request) {
	st, ok := w.status(r, r.PathValue("id"))
	if !ok {
		writeJSON(rw, http.StatusNotFound, map[string]string{"error": "unknown request_id"})
		return
	}
	writeJSON(rw, http.StatusOK, st)
}

func (w *WaitingRoom) status(r *http.Request, id string) (statusResp, bool) {
	h, err := w.store.get(r.Context(), id)
	if err != nil || len(h) == 0 {
		return statusResp{RequestID: id, State: "UNKNOWN"}, false
	}
	n := func(k string) int64 { v, _ := strconv.ParseInt(h[k], 10, 64); return v }
	st := statusResp{
		RequestID: id, State: h["state"], ArrivalSeq: n("arrival_seq"), AdmitSeq: n("admit_seq"),
		Node: h["node"], AdmitNode: h["admit_node"], Attempts: int(n("attempts")),
	}
	if a := n("admit_ts"); a > 0 {
		st.WaitMS = float64(a-n("arrival_ts")) / 1000
	}
	if d := n("done_ts"); d > 0 {
		st.TotalMS = float64(d-n("arrival_ts")) / 1000
	}
	if st.State == "WAITING" {
		st.Position = max(st.ArrivalSeq-w.store.admittedCount(r.Context()), 1)
	}
	return st, true
}

// POST /admin/reset?run=<label>: clears all waiting-room state (every node) and
// starts writing per-request logs to results/<label>/. Call between trials,
// together with the inventory's POST /reset.
func (w *WaitingRoom) handleReset(rw http.ResponseWriter, r *http.Request) {
	run := r.URL.Query().Get("run")
	if run == "" {
		run = "run-" + time.Now().Format("20060102-150405")
	}
	if !validRun(run) {
		writeJSON(rw, http.StatusBadRequest, map[string]string{"error": "run: letters, digits, . _ - only"})
		return
	}
	n, err := w.store.reset(r.Context(), run)
	if err != nil {
		writeJSON(rw, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "run": run, "requests_cleared": n})
}

// GET /admin/stats: this node's view, for quick checks during a run.
func (w *WaitingRoom) handleStats(rw http.ResponseWriter, r *http.Request) {
	writeJSON(rw, http.StatusOK, map[string]any{
		"node": w.cfg.NodeID, "mode": w.cfg.Mode, "run": w.reqLog.Run(), "epoch": w.epoch.Load(),
		"queue_depth": w.q.Depth(r.Context()), "admitted_global": w.store.admittedCount(r.Context()),
		"admit_rate": w.cfg.AdmitRate, "max_inflight": w.cfg.MaxInflight, "inventory": w.cfg.InventoryURL,
	})
}

func isFinal(s string) bool { return s == "SUCCESS" || s == "FULL" || s == "FAILED" }

func newID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "wr-" + hex.EncodeToString(b)
}

func writeJSON(rw http.ResponseWriter, code int, v any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(code)
	_ = json.NewEncoder(rw).Encode(v)
}
