package sim

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"time"
)

// PodSlot is one pod's reservation inside a node shutdown plan.
type PodSlot struct {
	PodName     string
	Priority    int
	PlannedAt   time.Time // virtual time the node intended to begin its stop (budget view)
	ActualStart time.Time // virtual time the stop actually began
	Deadline    time.Time // node-level hard cap for this pod (planned start + reserved budget)
	Position    int       // 1 = stopped first (least important)
	Of          int
	Budget      time.Duration // time actually reserved
	ForceKilled bool
}

// ShutdownState describes one node shutdown and its computed plan.
type ShutdownState struct {
	Index      int
	StartedAt  time.Time
	Deadline   time.Time
	Budget     time.Duration
	EndedAt    time.Time
	Slots      []*PodSlot
	byPod      map[string]*PodSlot
	stopped    map[string]bool
	active     bool
	endTimer   *Timer
	cursor     int
	chainTimer *Timer
}

// Node owns the clock, all pods and the shutdown scheduling policy.
type Node struct {
	Name      string
	clock     *Clock
	rng       *rand.Rand
	pods      []*Pod
	podByName map[string]*Pod
	shutdowns []*ShutdownState
	activeSD  *ShutdownState
	events    []Event
}

func NewNode(name string, clock *Clock, rng *rand.Rand) *Node {
	return &Node{Name: name, clock: clock, rng: rng, podByName: map[string]*Pod{}}
}

func (n *Node) Clock() *Clock               { return n.clock }
func (n *Node) Pods() []*Pod                { return n.pods }
func (n *Node) Pod(name string) *Pod        { return n.podByName[name] }
func (n *Node) Shutdowns() []*ShutdownState { return n.shutdowns }
func (n *Node) Events() []Event             { return n.events }

func (sd *ShutdownState) IsActive() bool { return sd.active }

// recordEvent appends to both the node timeline and, when a pod is named, the
// pod's own timeline.
func (n *Node) recordEvent(t EventType, pod, container, msg string) {
	ev := Event{Time: n.clock.Now(), Type: t, Pod: pod, Container: container, Message: msg}
	n.events = append(n.events, ev)
	if pod != "" {
		if p := n.podByName[pod]; p != nil {
			p.Events = append(p.Events, ev)
		}
	}
}

// AddPod creates a pod and starts its state machine at the current virtual time.
func (n *Node) AddPod(spec PodSpec, seed uint64) *Pod {
	p := newPod(spec, n, n.clock, seed, n.clock.Now())
	n.pods = append(n.pods, p)
	n.podByName[spec.Name] = p
	p.start()
	return p
}

// Shutdown initiates a node power-off. Rule:
//   - pods stop in ascending priority (least important first); the important
//     ones are deliberately left for last,
//   - each pod receives its full StopGrace unless the overall node budget
//     forces a smaller reservation; high-priority pods are reserved first so
//     their grace is protected,
//   - any pod still alive at the node's hard deadline is force-killed.
func (n *Node) Shutdown(budget time.Duration) *ShutdownState {
	now := n.clock.Now()
	sd := &ShutdownState{
		Index:     len(n.shutdowns) + 1,
		StartedAt: now,
		Deadline:  now.Add(budget),
		Budget:    budget,
		byPod:     map[string]*PodSlot{},
		stopped:   map[string]bool{},
		active:    true,
	}
	n.shutdowns = append(n.shutdowns, sd)
	n.activeSD = sd
	n.recordEvent(EvNodeShutdown, "", "", fmt.Sprintf("node shutdown #%d started, total budget %s (deadline %s)", sd.Index, budget, sd.Deadline.Format("15:04:05.000")))

	var alive []*Pod
	for _, p := range n.pods {
		if !p.Done() {
			alive = append(alive, p)
		}
	}
	// Stop order: lowest priority first; ties broken by creation time so the
	// schedule is deterministic.
	sort.SliceStable(alive, func(i, j int) bool {
		if alive[i].Spec.Priority != alive[j].Spec.Priority {
			return alive[i].Spec.Priority < alive[j].Spec.Priority
		}
		return alive[i].createdAt.Before(alive[j].createdAt)
	})

	// Reserve grace for the important (late-stopped) pods first. High priority
	// pods sit at the tail of the schedule, so walk from the back. Each gets
	// min(its StopGrace, remaining budget); the front of the queue gets what is
	// left, possibly zero (immediate SIGKILL) — the node cannot exceed budget.
	reserved := make([]time.Duration, len(alive))
	remaining := budget
	for i := len(alive) - 1; i >= 0; i-- {
		g := alive[i].Spec.StopGrace
		if g > remaining {
			g = remaining
		}
		if g < 0 {
			g = 0
		}
		reserved[i] = g
		remaining -= g
	}
	// Build slots. PlannedAt is the *budget view*: where each slot would start
	// if every pod used exactly its reservation. Actual execution is strictly
	// sequential (kickShutdown waits for the previous pod to finish), so a pod
	// that stops faster yields time to later (higher-priority) pods; one that
	// overruns is force-killed at its deadline and never blocks a peer.
	cursor := now
	for i, p := range alive {
		g := reserved[i]
		slot := &PodSlot{
			PodName:   p.Spec.Name,
			Priority:  p.Spec.Priority,
			PlannedAt: cursor,
			Deadline:  cursor.Add(g),
			Position:  i + 1,
			Of:        len(alive),
			Budget:    g,
		}
		if slot.Deadline.After(sd.Deadline) {
			slot.Deadline = sd.Deadline
		}
		sd.Slots = append(sd.Slots, slot)
		sd.byPod[p.Spec.Name] = slot
		p.ShutdownSlot = fmt.Sprintf("shutdown #%d slot %d/%d (priority %d, reserved %s, stop first = least important)", sd.Index, slot.Position, slot.Of, p.Spec.Priority, g)
		cursor = slot.Deadline
	}

	sd.endTimer = n.clock.At(sd.Deadline, func() { n.finishShutdown(sd) })
	n.kickShutdown(sd)
	return sd
}

// kickShutdown stops pods strictly one after another in slot order. It waits
// for the slot's planned time so a budgeted gap is respected, then starts the
// pod and returns; podDone re-enters after the pod reaches its terminal state.
func (n *Node) kickShutdown(sd *ShutdownState) {
	if !sd.active {
		return
	}
	if sd.cursor >= len(sd.Slots) {
		return
	}
	slot := sd.Slots[sd.cursor]
	now := n.clock.Now()
	if slot.PlannedAt.After(now) {
		sd.chainTimer = n.clock.At(slot.PlannedAt, func() {
			sd.chainTimer = nil
			n.kickShutdown(sd)
		})
		return
	}
	p := n.podByName[slot.PodName]
	sd.cursor++
	if p == nil || p.Done() {
		sd.stopped[slot.PodName] = true
		n.kickShutdown(sd)
		return
	}
	sd.stopped[slot.PodName] = true
	slot.ActualStart = now
	// Node-level cap for this pod. A zero budget means immediate force kill:
	// the node's remaining time could not cover even this pod's grace.
	nodeDeadline := slot.Deadline
	n.clock.At(nodeDeadline, func() {
		pp := n.podByName[slot.PodName]
		if pp == nil || pp.Done() {
			return
		}
		slot.ForceKilled = true
		// Drive the ordered state machine to completion with force kills, so
		// even a zero-budget slot observes main-first, reverse-sidecar order.
		for pp.ForceStopNextStage("SIGKILL: node shutdown budget for this pod exhausted") {
		}
	})
	p.RequestStop("node-shutdown")
}

func (n *Node) finishShutdown(sd *ShutdownState) {
	if !sd.active {
		return
	}
	sd.active = false
	sd.endTimer = nil
	sd.EndedAt = n.clock.Now()
	if sd.chainTimer != nil {
		n.clock.Cancel(sd.chainTimer)
		sd.chainTimer = nil
	}
	var killed int
	for _, p := range n.pods {
		if !p.Done() {
			// Hard node deadline: beginStop first so timestamps and reverse-
			// teardown bookkeeping stay valid, then drive the ordered state
			// machine to completion entirely with force kills.
			p.beginStop("node-shutdown")
			for p.ForceStopNextStage("SIGKILL: node shutdown hard deadline reached") {
				killed++
			}
			if !p.Done() {
				p.finalizeStop()
			}
		}
	}
	n.activeSD = nil
	n.recordEvent(EvNodeShutdownEnd, "", "", fmt.Sprintf("node shutdown #%d complete at %s, containers force-killed at cap: %d", sd.Index, sd.EndedAt.Format("15:04:05.000"), killed))
}

// podDone is called by a pod when it reaches its terminal state: re-drive an
// active shutdown so the next slot starts immediately.
func (n *Node) podDone(p *Pod) {
	if n.activeSD != nil && n.activeSD.active {
		n.kickShutdown(n.activeSD)
	}
}
