package main

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

// Ticket is one student's request as it moves through the waiting room.
type Ticket struct {
	RequestID  string
	StudentID  string
	CourseID   string
	Node       string // node that accepted the join
	ArrivalSeq int64  // global arrival order (Redis counter)
	ArrivalUS  int64  // Redis clock, microseconds
	AdmitSeq   int64  // global admission order (Redis counter)
	AdmitUS    int64
	AdmitNode  string // node that admitted and forwarded it
	epoch      int64  // reset generation this ticket belongs to
}

// Queue is the admission policy under test in Experiment 1.
type Queue interface {
	Join(ctx context.Context, t *Ticket) (JoinResult, error)
	// Pop returns the next request to admit (with admission seq assigned), or nil if none.
	Pop(ctx context.Context) (*Ticket, error)
	Depth(ctx context.Context) int64
	// Idle blocks briefly when Pop found nothing.
	Idle(ctx context.Context)
	Reset()
}

// ---- global: one FIFO in Redis shared by every node --------------------------
//
// Admission follows arrival order exactly (join and pop are each one atomic
// script), at the cost of a Redis round trip per admission from every node.

type globalQueue struct {
	s    *Store
	cfg  Config
	idle time.Duration
}

func (g *globalQueue) Join(ctx context.Context, t *Ticket) (JoinResult, error) {
	return g.s.join(ctx, t, g.cfg.MaxQueue, true)
}

func (g *globalQueue) Pop(ctx context.Context) (*Ticket, error) {
	return g.s.popGlobal(ctx, g.cfg.NodeID)
}

func (g *globalQueue) Depth(ctx context.Context) int64 { return g.s.queueLen(ctx) }

func (g *globalQueue) Idle(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(g.idle):
	}
}

func (g *globalQueue) Reset() {}

// ---- local: each node admits from its own queue --------------------------------
//
// Arrivals are still numbered by the shared Redis counter (so fairness can be
// measured), but each node only orders the requests it received. With several
// nodes behind a load balancer, a node with a shorter queue admits later
// arrivals before another node's earlier ones: that drift is what we measure.

type localQueue struct {
	s      *Store
	cfg    Config
	mu     sync.Mutex
	h      ticketHeap
	notify chan struct{}
}

func newLocalQueue(s *Store, cfg Config) *localQueue {
	return &localQueue{s: s, cfg: cfg, notify: make(chan struct{}, 1)}
}

func (l *localQueue) Join(ctx context.Context, t *Ticket) (JoinResult, error) {
	if l.cfg.MaxQueue > 0 && l.Depth(ctx) >= l.cfg.MaxQueue {
		return joinFull, nil
	}
	r, err := l.s.join(ctx, t, 0, false)
	if err != nil || r != joinOK {
		return r, err
	}
	l.mu.Lock()
	heap.Push(&l.h, t)
	l.mu.Unlock()
	select {
	case l.notify <- struct{}{}:
	default:
	}
	return joinOK, nil
}

func (l *localQueue) Pop(ctx context.Context) (*Ticket, error) {
	l.mu.Lock()
	if l.h.Len() == 0 {
		l.mu.Unlock()
		return nil, nil
	}
	t := heap.Pop(&l.h).(*Ticket)
	l.mu.Unlock()
	if err := l.s.admitLocal(ctx, t, l.cfg.NodeID); err != nil {
		l.mu.Lock()
		heap.Push(&l.h, t) // put it back; it keeps its arrival position
		l.mu.Unlock()
		return nil, err
	}
	return t, nil
}

func (l *localQueue) Depth(context.Context) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return int64(l.h.Len())
}

func (l *localQueue) Idle(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-l.notify:
	case <-time.After(50 * time.Millisecond):
	}
}

func (l *localQueue) Reset() {
	l.mu.Lock()
	l.h = nil
	l.mu.Unlock()
}

// ticketHeap orders by arrival sequence, so a node always admits the earliest
// arrival it holds even if concurrent joins finished out of order.
type ticketHeap []*Ticket

func (h ticketHeap) Len() int            { return len(h) }
func (h ticketHeap) Less(i, j int) bool  { return h[i].ArrivalSeq < h[j].ArrivalSeq }
func (h ticketHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *ticketHeap) Push(x interface{}) { *h = append(*h, x.(*Ticket)) }
func (h *ticketHeap) Pop() interface{} {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return t
}
