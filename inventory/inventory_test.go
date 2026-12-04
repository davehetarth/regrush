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
			inv, err := NewInventory(s, 1, 30, 10000)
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
			inv, _ := NewInventory(s, 1, 30, 10)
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
	inv, _ := NewInventory("lock", 1, 2, 10)
	want := []Status{StatusSuccess, StatusSuccess, StatusFull}
	for i, w := range want {
		if st, _ := inv.Register("C000", fmt.Sprintf("r%d", i)); st != w {
			t.Fatalf("request %d: got %s, want %s", i, st, w)
		}
	}
}

func TestUnknownCourse(t *testing.T) {
	inv, _ := NewInventory("lock", 1, 30, 10)
	if _, err := inv.Register("NOPE", "r1"); err != ErrUnknownCourse {
		t.Fatalf("want ErrUnknownCourse, got %v", err)
	}
}
