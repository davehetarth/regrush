package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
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
	port := flag.Int("port", 8081, "port to listen on")
	strategy := flag.String("strategy", "lock", "concurrency strategy: lock | occ")
	numCourses := flag.Int("courses", 100, "number of course sections (IDs C000, C001, ...)")
	capacity := flag.Int("capacity", 30, "seats per section")
	maxAttempts := flag.Int("occ-max-attempts", 10, "OCC: compare-and-swap attempts before RETRY")
	flag.Parse()

	inv, err := NewInventory(*strategy, *numCourses, *capacity, *maxAttempts)
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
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
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	addr := fmt.Sprintf(":%d", *port)
	log.Printf("inventory listening on %s (strategy=%s, courses=%d, capacity=%d)",
		addr, *strategy, *numCourses, *capacity)
	log.Fatal(http.ListenAndServe(addr, mux))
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

		status, err := inv.Register(req.CourseID, req.RequestID)
		if errors.Is(err, ErrUnknownCourse) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown course_id"})
			return
		}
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
