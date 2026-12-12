package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"
)

type WaitingRoom struct {
	cfg     Config
	store   *Store
	q       Queue
	m       *Metrics
	reqLog  *ReqLog
	client  *http.Client
	limiter *rate.Limiter // nil = unlimited
	epoch   atomic.Int64  // bumped on every reset

	waitersMu sync.Mutex
	waiters   map[string][]chan string // request_id -> clients blocked in /join?wait=1

	forwards sync.WaitGroup
}

func newWaitingRoom(cfg Config, store *Store, q Queue, m *Metrics, rl *ReqLog) *WaitingRoom {
	w := &WaitingRoom{
		cfg: cfg, store: store, q: q, m: m, reqLog: rl,
		waiters: make(map[string][]chan string),
		client: &http.Client{
			Timeout: cfg.InventoryTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        cfg.MaxInflight * 2,
				MaxIdleConnsPerHost: cfg.MaxInflight * 2,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
	if cfg.AdmitRate > 0 {
		w.limiter = rate.NewLimiter(rate.Limit(cfg.AdmitRate), 1)
	}
	return w
}

// dispatch is the admission loop: take a free in-flight slot, wait for the
// rate limiter, admit the next request, and forward it to the inventory.
func (w *WaitingRoom) dispatch(ctx context.Context) {
	slots := make(chan struct{}, w.cfg.MaxInflight)
	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		if w.limiter != nil {
			if err := w.limiter.Wait(ctx); err != nil {
				return
			}
		}
		t, err := w.q.Pop(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("pop: %v", err)
		}
		if t == nil || t.StudentID == "" { // empty queue (or state wiped by a reset)
			<-slots
			w.q.Idle(ctx)
			continue
		}
		if t.epoch == 0 {
			t.epoch = w.epoch.Load()
		}
		w.forwards.Add(1)
		w.m.inflight.Inc()
		go func() {
			defer func() { <-slots; w.m.inflight.Dec(); w.forwards.Done() }()
			w.forward(t)
		}()
	}
}

type registerReq struct {
	RequestID string `json:"request_id"`
	StudentID string `json:"student_id"`
	CourseID  string `json:"course_id"`
	ArrivalTS int64  `json:"arrival_ts"` // unix milliseconds, from the shared Redis clock
}

type registerResp struct {
	Status    string `json:"status"`
	RequestID string `json:"request_id"`
}

// forward sends an admitted request to the inventory. RETRY (or a network
// error) is resent with the same request_id, which the inventory treats as
// idempotent, with exponential backoff and jitter.
func (w *WaitingRoom) forward(t *Ticket) {
	w.m.admitted.Inc()
	w.m.wait.Observe(float64(t.AdmitUS-t.ArrivalUS) / 1e6)
	w.m.drift.Observe(float64(abs(t.AdmitSeq - t.ArrivalSeq)))

	body, _ := json.Marshal(registerReq{t.RequestID, t.StudentID, t.CourseID, t.ArrivalUS / 1000})
	result, attempts := "", 0
	backoff := w.cfg.RetryBase
	start := time.Now()
	for attempts < w.cfg.MaxAttempts {
		attempts++
		status, err := w.callInventory(body)
		if err == nil && (status == "SUCCESS" || status == "FULL") {
			result = status
			break
		}
		if attempts == w.cfg.MaxAttempts || w.epoch.Load() != t.epoch {
			break
		}
		w.m.retries.Inc()
		time.Sleep(backoff/2 + rand.N(backoff/2+1))
		backoff = min(backoff*2, w.cfg.RetryMax)
	}
	invMS := float64(time.Since(start).Microseconds()) / 1000
	if result == "" {
		result = "FAILED"
	}

	if w.epoch.Load() != t.epoch {
		return // a reset happened while this was in flight; it belongs to the old run
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	doneUS, err := w.store.finish(ctx, t, result, attempts)
	if err != nil {
		log.Printf("finish %s: %v", t.RequestID, err)
		doneUS = time.Now().UnixMicro()
	}
	w.m.completed.WithLabelValues(result).Inc()
	w.m.total.Observe(float64(doneUS-t.ArrivalUS) / 1e6)
	w.reqLog.Write([]string{
		t.RequestID, w.reqLog.Run(), t.Node, t.AdmitNode, t.StudentID, t.CourseID,
		i64(t.ArrivalSeq), i64(t.AdmitSeq), i64(t.ArrivalUS), i64(t.AdmitUS), i64(doneUS),
		result, strconv.Itoa(attempts), strconv.FormatFloat(invMS, 'f', 3, 64),
	})
}

// callInventory returns the "status" field of one POST /register. The body is
// read for every HTTP code: the router answers RETRY with a 503.
func (w *WaitingRoom) callInventory(body []byte) (string, error) {
	start := time.Now()
	resp, err := w.client.Post(w.cfg.InventoryURL+"/register", "application/json", bytes.NewReader(body))
	if err != nil {
		w.m.invCalls.WithLabelValues("error").Inc()
		return "", err
	}
	defer resp.Body.Close()
	var r registerResp
	err = json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&r)
	w.m.invLatency.Observe(time.Since(start).Seconds())
	switch {
	case err != nil:
		w.m.invCalls.WithLabelValues("error").Inc()
		return "", fmt.Errorf("register: HTTP %d, bad body: %w", resp.StatusCode, err)
	case r.Status == "SUCCESS", r.Status == "FULL", r.Status == "RETRY":
		w.m.invCalls.WithLabelValues(r.Status).Inc()
		return r.Status, nil
	default:
		w.m.invCalls.WithLabelValues("error").Inc()
		return "", fmt.Errorf("register: HTTP %d, unknown status %q", resp.StatusCode, r.Status)
	}
}

// ---- completion notices and resets, shared by all nodes over Redis pub/sub ----

func (w *WaitingRoom) listen(ctx context.Context) {
	ps := w.store.rdb.Subscribe(ctx, chanEvents, chanControl)
	defer ps.Close()
	ch := ps.Channel(redis.WithChannelSize(10000))
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			id, val, _ := strings.Cut(msg.Payload, "|")
			switch msg.Channel {
			case chanEvents:
				w.notify(id, val)
			case chanControl:
				if id == "reset" {
					w.applyReset(val)
				}
			}
		}
	}
}

func (w *WaitingRoom) addWaiter(id string, ch chan string) {
	w.waitersMu.Lock()
	w.waiters[id] = append(w.waiters[id], ch)
	w.waitersMu.Unlock()
}

func (w *WaitingRoom) removeWaiter(id string, ch chan string) {
	w.waitersMu.Lock()
	defer w.waitersMu.Unlock()
	list := w.waiters[id]
	for i, c := range list {
		if c == ch {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(w.waiters, id)
	} else {
		w.waiters[id] = list
	}
}

func (w *WaitingRoom) notify(id, state string) {
	w.waitersMu.Lock()
	list := w.waiters[id]
	delete(w.waiters, id)
	w.waitersMu.Unlock()
	for _, c := range list {
		c <- state // buffered(1), one send per channel
	}
}

func (w *WaitingRoom) applyReset(run string) {
	w.epoch.Add(1)
	w.q.Reset()
	w.waitersMu.Lock()
	old := w.waiters
	w.waiters = make(map[string][]chan string)
	w.waitersMu.Unlock()
	for _, list := range old {
		for _, c := range list {
			c <- "RESET"
		}
	}
	if validRun(run) {
		if err := w.reqLog.Rotate(run, true); err != nil {
			log.Printf("rotate log to %q: %v", run, err)
		}
	}
	log.Printf("reset: run=%s epoch=%d", run, w.epoch.Load())
}

func (w *WaitingRoom) reportDepth(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			w.m.depth.Set(float64(w.q.Depth(ctx)))
			w.reqLog.Flush()
		}
	}
}

// drain waits (bounded) for in-flight forwards at shutdown.
func (w *WaitingRoom) drain(d time.Duration) error {
	done := make(chan struct{})
	go func() { w.forwards.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(d):
		return errors.New("timed out waiting for in-flight requests")
	}
}

func abs(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

func i64(x int64) string { return strconv.FormatInt(x, 10) }
