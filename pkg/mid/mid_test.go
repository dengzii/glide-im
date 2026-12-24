package mid

import (
	"sync"
	"testing"
)

func TestNextUniqueConcurrent(t *testing.T) {
	const goroutines = 32
	const perGoroutine = 5000
	ids := make(chan int64, goroutines*perGoroutine)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				ids <- Next()
			}
		}()
	}
	wg.Wait()
	close(ids)
	seen := make(map[int64]struct{}, goroutines*perGoroutine)
	for id := range ids {
		if id <= 0 {
			t.Fatalf("non-positive id: %d", id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate id: %d", id)
		}
		seen[id] = struct{}{}
	}
	if len(seen) != goroutines*perGoroutine {
		t.Fatalf("count = %d, want %d", len(seen), goroutines*perGoroutine)
	}
}

func TestNextMonotonic(t *testing.T) {
	var prev int64
	for i := 0; i < 10000; i++ {
		id := Next()
		if id <= prev {
			t.Fatalf("id %d not greater than previous %d", id, prev)
		}
		prev = id
	}
}

func TestSetNodeMask(t *testing.T) {
	SetNode(1<<10 | 5) // low bits = 5
	defer SetNode(0)
	id := Next()
	if got := (id >> seqBits) & maxNode; got != 5 {
		t.Fatalf("node bits = %d, want 5", got)
	}
}
