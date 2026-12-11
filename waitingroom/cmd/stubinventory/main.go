// Command stubinventory imitates the inventory router's API (POST /register,
// GET /audit, POST /reset) so the waiting room can be tested without the real
// inventory. It follows the agreed contract: status SUCCESS | FULL | RETRY,
// RETRY is sent with HTTP 503, and resends with the same request_id never
// double-book.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

type store struct {
	mu       sync.Mutex
	capacity int
	seats    map[string]int    // course -> seats left
	done     map[string]string // request_id -> SUCCESS | FULL (final answers are remembered)
	booked   map[string]int    // course -> successful bookings
}

func newStore(courses, capacity int) *store {
	s := &store{capacity: capacity}
	s.reset(courses)
	return s
}

func (s *store) reset(courses int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seats, s.done, s.booked = map[string]int{}, map[string]string{}, map[string]int{}
	for i := 0; i < courses; i++ {
		s.seats[fmt.Sprintf("C%03d", i)] = s.capacity
	}
}

func main() {
	port := flag.Int("port", 8081, "HTTP port")
	courses := flag.Int("courses", 100, "number of courses (C000..)")
	capacity := flag.Int("capacity", 30, "seats per course")
	retryProb := flag.Float64("retry-prob", 0.05, "probability of answering RETRY (simulates a shard being down)")
	latency := flag.Duration("latency", 2*time.Millisecond, "artificial processing time per call")
	flag.Parse()

	s := newStore(*courses, *capacity)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /register", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RequestID string `json:"request_id"`
			StudentID string `json:"student_id"`
			CourseID  string `json:"course_id"`
			ArrivalTS int64  `json:"arrival_ts"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RequestID == "" {
			http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
			return
		}
		time.Sleep(*latency)
		if rand.Float64() < *retryProb {
			reply(w, http.StatusServiceUnavailable, "RETRY", req.RequestID)
			return
		}
		s.mu.Lock()
		status, seen := s.done[req.RequestID]
		if !seen {
			left, ok := s.seats[req.CourseID]
			switch {
			case !ok, left <= 0:
				status = "FULL"
			default:
				s.seats[req.CourseID] = left - 1
				s.booked[req.CourseID]++
				status = "SUCCESS"
			}
			s.done[req.RequestID] = status
		}
		s.mu.Unlock()
		reply(w, http.StatusOK, status, req.RequestID)
	})
	mux.HandleFunc("GET /audit", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		over, total := 0, 0
		for c, n := range s.booked {
			total += n
			if n > s.capacity {
				over += n - s.capacity
				log.Printf("OVERBOOKED %s: %d/%d", c, n, s.capacity)
			}
		}
		json.NewEncoder(w).Encode(map[string]int{"overbooked_seats": over, "total_bookings": total})
	})
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		s.reset(*courses)
		w.Write([]byte(`{"ok":true}` + "\n"))
	})
	log.Printf("stub inventory on :%d (%d courses x %d seats, retry-prob %.2f)", *port, *courses, *capacity, *retryProb)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", *port), mux))
}

func reply(w http.ResponseWriter, code int, status, id string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"status": status, "request_id": id})
}
