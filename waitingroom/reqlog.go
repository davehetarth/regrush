package main

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// ReqLog writes one CSV row per finished request to <dir>/<run>/<node>.csv.
// scripts/fairness.py merges the files of a run to compute fairness offline.
type ReqLog struct {
	mu   sync.Mutex
	dir  string
	node string
	run  string
	f    *os.File
	w    *csv.Writer
}

var reqLogHeader = []string{
	"request_id", "run", "accept_node", "admit_node", "student_id", "course_id",
	"arrival_seq", "admit_seq", "arrival_us", "admit_us", "done_us",
	"result", "attempts", "inventory_ms",
}

func openReqLog(dir, node, run string) (*ReqLog, error) {
	l := &ReqLog{dir: dir, node: safeName(node)}
	return l, l.Rotate(run, false)
}

// Rotate closes the current file and switches to <dir>/<run>/<node>.csv.
// truncate=true (a reset) starts the file over; false (a node restart) appends.
func (l *ReqLog) Rotate(run string, truncate bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closeLocked()
	d := filepath.Join(l.dir, run)
	if err := os.MkdirAll(d, 0o755); err != nil {
		return err
	}
	path := filepath.Join(d, l.node+".csv")
	_, statErr := os.Stat(path)
	flags := os.O_CREATE | os.O_APPEND | os.O_WRONLY
	if truncate {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return err
	}
	l.f, l.w, l.run = f, csv.NewWriter(f), run
	if truncate || os.IsNotExist(statErr) {
		_ = l.w.Write(reqLogHeader)
	}
	return nil
}

func (l *ReqLog) Write(rec []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.w != nil {
		_ = l.w.Write(rec)
		l.w.Flush() // whole rows only, so a file read mid-run never ends in a partial row
	}
}

func (l *ReqLog) Run() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.run
}

func (l *ReqLog) Flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.w != nil {
		l.w.Flush()
	}
}

func (l *ReqLog) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closeLocked()
}

func (l *ReqLog) closeLocked() {
	if l.w != nil {
		l.w.Flush()
		_ = l.f.Close()
		l.w, l.f = nil, nil
	}
}

func safeName(s string) string {
	s = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' {
			return r
		}
		return '_'
	}, s)
	if s == "" || s == "." || s == ".." {
		return "node"
	}
	return s
}
