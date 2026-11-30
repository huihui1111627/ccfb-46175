package sim

import (
	"container/heap"
	"time"
)

// Clock is a deterministic, manually-driven virtual clock. Timers are stored in
// a min-heap ordered by fire time (FIFO for ties). The simulation loop pops
// timers one at a time; nothing happens on its own, so headless self-tests are
// fully reproducible and the web UI can pause, single-step or fast-forward.
type Clock struct {
	now    time.Time
	timers timerHeap
	seq    uint64
}

// Timer is a handle returned by After/At. Cancel removes it if it has not fired.
type Timer struct {
	id     uint64
	fireAt time.Time
	seq    uint64
	fn     func()
	index  int
}

func NewClock(start time.Time) *Clock {
	return &Clock{now: start}
}

func (c *Clock) Now() time.Time { return c.now }

// After schedules fn after d of virtual time.
func (c *Clock) After(d time.Duration, fn func()) *Timer {
	return c.At(c.now.Add(d), fn)
}

// At schedules fn at virtual time t.
func (c *Clock) At(at time.Time, fn func()) *Timer {
	c.seq++
	timer := &Timer{id: c.seq, fireAt: at, seq: c.seq, fn: fn, index: len(c.timers)}
	heap.Push(&c.timers, timer)
	return timer
}

// Cancel removes a pending timer. Returns false if it already fired or was
// cancelled. Cancelling nil is a no-op.
func (c *Clock) Cancel(t *Timer) bool {
	if t == nil || t.index < 0 {
		return false
	}
	heap.Remove(&c.timers, t.index)
	t.index = -1
	return true
}

func (c *Clock) Pending() int { return c.timers.Len() }

// Next returns the earliest pending fire time, or zero Time if none.
func (c *Clock) Next() (time.Time, bool) {
	if c.timers.Len() == 0 {
		return time.Time{}, false
	}
	return c.timers[0].fireAt, true
}

// Step pops the earliest timer, advances the clock to its fire time and runs
// it. New timers scheduled by the callback (even at the same instant) are
// preserved. Returns false when no timers remain.
func (c *Clock) Step() bool {
	if c.timers.Len() == 0 {
		return false
	}
	t := heap.Pop(&c.timers).(*Timer)
	t.index = -1
	if t.fireAt.After(c.now) {
		c.now = t.fireAt
	}
	t.fn()
	return true
}

// RunUntil fires every timer at or before deadline.
func (c *Clock) RunUntil(deadline time.Time) {
	for c.timers.Len() > 0 && !c.timers[0].fireAt.After(deadline) {
		c.Step()
	}
	if c.now.Before(deadline) {
		c.now = deadline
	}
}

// Run drains the heap. Callers must guarantee termination (the pod/node state
// machines always reach a terminal state, so real runs do).
func (c *Clock) Run() {
	for c.Step() {
	}
}

type timerHeap []*Timer

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	if h[i].fireAt.Equal(h[j].fireAt) {
		return h[i].seq < h[j].seq
	}
	return h[i].fireAt.Before(h[j].fireAt)
}
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *timerHeap) Push(x any) {
	t := x.(*Timer)
	t.index = len(*h)
	*h = append(*h, t)
}
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	t.index = -1
	*h = old[:n-1]
	return t
}
