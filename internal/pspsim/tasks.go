package pspsim

import "sync"

// tasks tracks goroutines. A sync.WaitGroup does not fit, because it forbids starting
// the first goroutine while another one calls Wait, and requests arrive at any time.
type tasks struct {
	mu      sync.Mutex
	idle    *sync.Cond
	running int
}

func newTasks() *tasks {
	t := &tasks{}
	t.idle = sync.NewCond(&t.mu)
	return t
}

func (t *tasks) start(fn func()) {
	t.mu.Lock()
	t.running++
	t.mu.Unlock()
	go func() {
		defer func() {
			t.mu.Lock()
			defer t.mu.Unlock()
			t.running--
			if t.running == 0 {
				t.idle.Broadcast()
			}
		}()
		fn()
	}()
}

func (t *tasks) wait() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for t.running > 0 {
		t.idle.Wait()
	}
}
