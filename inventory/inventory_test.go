package main

import (
	"fmt"
	"sync"
	"testing"
)

// hammer sends n concurrent registrations for one course and counts the answers.
func hammer(t *testing.T, inv *Inventory, courseID string, n int, sameID bool) map[Status]int {
	t.Helper()
	var mu sync.Mutex
	var wg sync.WaitGroup
	counts := map[Status]int{}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("req-%d", i)
			if sameID {
				id = "req-dup"
			}
			st, err := inv.Register(courseID, id)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			counts[st]++
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	return counts
}

func TestNoOverbooking(t *testing.T) {
	for _, s := range []string{"lock", "occ"} {
		t.Run(s, func(t *testing.T) {
			inv, err := NewInventory(s, 1, 30, 10000, 0, 1)
			if err != nil {
				t.Fatal(err)
			}
			counts := hammer(t, inv, "C000", 2000, false)
			if counts[StatusSuccess] != 30 {
				t.Fatalf("want 30 successes, got %d (%v)", counts[StatusSuccess], counts)
			}
			if rep := inv.Audit(); !rep.OK {
				t.Fatalf("audit failed: %+v", rep.Courses[0])
			}
		})
	}
}

func TestRetriedRequestBooksOnce(t *testing.T) {
	for _, s := range []string{"lock", "occ"} {
		t.Run(s, func(t *testing.T) {
			inv, _ := NewInventory(s, 1, 30, 10, 0, 1)
			hammer(t, inv, "C000", 200, true)
			if got := inv.Audit().Courses[0].Confirmed; got != 1 {
				t.Fatalf("same request_id booked %d seats, want 1", got)
			}
			if st, _ := inv.Register("C000", "req-dup"); st != StatusSuccess {
				t.Fatalf("repeat of a booked request returned %s, want SUCCESS", st)
			}
		})
	}
}

func TestFullSection(t *testing.T) {
	inv, _ := NewInventory("lock", 1, 2, 10, 0, 1)
	want := []Status{StatusSuccess, StatusSuccess, StatusFull}
	for i, w := range want {
		if st, _ := inv.Register("C000", fmt.Sprintf("r%d", i)); st != w {
			t.Fatalf("request %d: got %s, want %s", i, st, w)
		}
	}
}

func TestUnknownCourse(t *testing.T) {
	inv, _ := NewInventory("lock", 1, 30, 10, 0, 1)
	if _, err := inv.Register("NOPE", "r1"); err != ErrUnknownCourse {
		t.Fatalf("want ErrUnknownCourse, got %v", err)
	}
}

func TestShardOwnership(t *testing.T) {
	inv, err := NewInventory("lock", 10, 30, 10, 1, 2) // shard 1 of 2 owns odd courses
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inv.Register("C001", "r1"); err != nil {
		t.Fatalf("C001 should belong to shard 1: %v", err)
	}
	if _, err := inv.Register("C000", "r2"); err != ErrUnknownCourse {
		t.Fatalf("C000 should not belong to shard 1, got %v", err)
	}
	if n := len(inv.Audit().Courses); n != 5 {
		t.Fatalf("shard 1 should own 5 of 10 courses, owns %d", n)
	}
}

func TestCourseIndex(t *testing.T) {
	if n, err := courseIndex("C042"); err != nil || n != 42 {
		t.Fatalf("C042 -> %d, %v", n, err)
	}
	for _, bad := range []string{"", "C", "X001", "Cabc", "C-1"} {
		if _, err := courseIndex(bad); err == nil {
			t.Fatalf("%q should be rejected", bad)
		}
	}
}
