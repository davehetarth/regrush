package main

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
)

type Status string

const (
	StatusSuccess Status = "SUCCESS"
	StatusFull    Status = "FULL"
	StatusRetry   Status = "RETRY"
)

var ErrUnknownCourse = errors.New("unknown course")

// Course IDs are C000, C001, ... The number decides which shard owns it.
func courseName(i int) string { return fmt.Sprintf("C%03d", i) }

func courseIndex(id string) (int, error) {
	if len(id) < 2 || id[0] != 'C' {
		return 0, ErrUnknownCourse
	}
	n, err := strconv.Atoi(id[1:])
	if err != nil || n < 0 {
		return 0, ErrUnknownCourse
	}
	return n, nil
}

// Course holds the seat state for one section. Only the fields for the
// active strategy are used.
type Course struct {
	ID       string
	Capacity int

	// Strategy "lock": a mutex guards remaining.
	mu        sync.Mutex
	remaining int

	// Strategy "occ": version (high 32 bits) and remaining seats (low 32 bits)
	// packed into one word, so a single compare-and-swap checks the version
	// and updates the count together, like a versioned row in a database.
	state atomic.Uint64

	confirmed atomic.Int64 // SUCCESS responses issued; checked separately by Audit
	seen      sync.Map     // request_id -> *result, so retries never double-book
}

type result struct {
	done   chan struct{} // closed once status is final
	status Status
}

type Inventory struct {
	strategy    string
	maxAttempts int
	courses     map[string]*Course // fixed at startup; read-only afterwards
	order       []*Course          // same courses, in ID order, for audit output

	requests, successes, fulls, retries, duplicates, attempts atomic.Int64
}

// NewInventory creates the courses this shard owns: course i belongs to
// shard i % numShards. With numShards = 1, one instance owns every course.
func NewInventory(strategy string, numCourses, capacity, maxAttempts, shardID, numShards int) (*Inventory, error) {
	if strategy != "lock" && strategy != "occ" {
		return nil, fmt.Errorf("unknown strategy %q (want lock or occ)", strategy)
	}
	if numCourses <= 0 || capacity <= 0 || maxAttempts <= 0 {
		return nil, errors.New("courses, capacity and occ-max-attempts must be positive")
	}
	if numShards <= 0 || shardID < 0 || shardID >= numShards {
		return nil, fmt.Errorf("shard-id must be in [0, %d)", numShards)
	}
	inv := &Inventory{
		strategy:    strategy,
		maxAttempts: maxAttempts,
		courses:     make(map[string]*Course),
	}
	for i := 0; i < numCourses; i++ {
		if i%numShards != shardID {
			continue
		}
		c := &Course{ID: courseName(i), Capacity: capacity}
		inv.courses[c.ID] = c
		inv.order = append(inv.order, c)
	}
	inv.Reset()
	return inv, nil
}

// Register tries to claim one seat in courseID for requestID.
// The same requestID always gets the same final answer.
func (inv *Inventory) Register(courseID, requestID string) (Status, error) {
	c, ok := inv.courses[courseID]
	if !ok {
		return "", ErrUnknownCourse
	}
	inv.requests.Add(1)

	// Idempotency: the first request with this ID claims it.
	// A duplicate gets the stored answer, or RETRY if the first is still running.
	r := &result{done: make(chan struct{})}
	if prev, loaded := c.seen.LoadOrStore(requestID, r); loaded {
		inv.duplicates.Add(1)
		p := prev.(*result)
		select {
		case <-p.done:
			return p.status, nil
		default:
			return StatusRetry, nil
		}
	}

	var status Status
	var tries int
	if inv.strategy == "lock" {
		status, tries = c.claimLocked()
	} else {
		status, tries = c.claimOptimistic(inv.maxAttempts)
	}
	inv.attempts.Add(int64(tries))
	if tries > 1 {
		occConflicts.Add(float64(tries - 1))
	}

	switch status {
	case StatusSuccess:
		c.confirmed.Add(1)
		inv.successes.Add(1)
	case StatusFull:
		inv.fulls.Add(1)
	case StatusRetry:
		inv.retries.Add(1)
		c.seen.Delete(requestID) // nothing was booked, so let the client try again
	}
	r.status = status
	close(r.done)
	return status, nil
}

// Strategy 1: pessimistic locking. Requests for a course run one at a time.
func (c *Course) claimLocked() (Status, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.remaining <= 0 {
		return StatusFull, 1
	}
	c.remaining--
	return StatusSuccess, 1
}

// Strategy 2: optimistic concurrency. Read the version, compute the new
// state, and commit only if nobody changed it in between; otherwise retry.
func (c *Course) claimOptimistic(maxAttempts int) (Status, int) {
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		old := c.state.Load()
		version, left := old>>32, uint32(old)
		if left == 0 {
			return StatusFull, attempt
		}
		next := (version+1)<<32 | uint64(left-1)
		if c.state.CompareAndSwap(old, next) {
			return StatusSuccess, attempt
		}
	}
	return StatusRetry, maxAttempts
}

func (c *Course) seatsLeft(strategy string) int {
	if strategy == "lock" {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.remaining
	}
	return int(uint32(c.state.Load()))
}

// Reset restores every course to full capacity. Call it between trials,
// not while load is running.
func (inv *Inventory) Reset() {
	for _, c := range inv.order {
		c.mu.Lock()
		c.remaining = c.Capacity
		c.mu.Unlock()
		c.state.Store(uint64(c.Capacity))
		c.confirmed.Store(0)
		c.seen.Range(func(k, _ any) bool {
			c.seen.Delete(k)
			return true
		})
	}
	for _, ctr := range []*atomic.Int64{&inv.requests, &inv.successes, &inv.fulls,
		&inv.retries, &inv.duplicates, &inv.attempts} {
		ctr.Store(0)
	}
}

type CourseAudit struct {
	CourseID   string `json:"course_id"`
	Capacity   int    `json:"capacity"`
	Confirmed  int64  `json:"confirmed"`
	Remaining  int    `json:"remaining"`
	Overbooked bool   `json:"overbooked"`
	Consistent bool   `json:"consistent"` // confirmed + remaining == capacity
}

type AuditReport struct {
	Strategy           string        `json:"strategy"`
	OK                 bool          `json:"ok"`
	OverbookedSections int           `json:"overbooked_sections"`
	Courses            []CourseAudit `json:"courses"`
}

// Audit compares the SUCCESS count with each course's capacity and seat count.
func (inv *Inventory) Audit() AuditReport {
	rep := AuditReport{Strategy: inv.strategy, OK: true}
	for _, c := range inv.order {
		confirmed := c.confirmed.Load()
		left := c.seatsLeft(inv.strategy)
		a := CourseAudit{
			CourseID:   c.ID,
			Capacity:   c.Capacity,
			Confirmed:  confirmed,
			Remaining:  left,
			Overbooked: confirmed > int64(c.Capacity),
			Consistent: confirmed+int64(left) == int64(c.Capacity),
		}
		if a.Overbooked {
			rep.OverbookedSections++
		}
		if a.Overbooked || !a.Consistent {
			rep.OK = false
		}
		rep.Courses = append(rep.Courses, a)
	}
	return rep
}

func (inv *Inventory) Stats() map[string]any {
	return map[string]any{
		"strategy":   inv.strategy,
		"requests":   inv.requests.Load(),
		"successes":  inv.successes.Load(),
		"full":       inv.fulls.Load(),
		"retries":    inv.retries.Load(),
		"duplicates": inv.duplicates.Load(),
		"attempts":   inv.attempts.Load(), // > requests means OCC conflicts happened
	}
}
