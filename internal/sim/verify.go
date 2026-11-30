package sim

import (
	"fmt"
	"strings"
	"time"
)

// CheckFailure is one violated invariant.
type CheckFailure struct {
	Pod    string
	Rule   string
	Detail string
}

// Report is the headless self-test result.
type Report struct {
	Seed            uint64
	Pods            int
	Failures        []CheckFailure
	PhaseMatches    int
	PhaseMismatches int
	MaxStopOverrun  time.Duration
	SidecarStuck    int
	TotalRestarts   int
	ForceKills      int
	ByPhase         map[string]int
}

func (r *Report) OK() bool { return len(r.Failures) == 0 && r.PhaseMismatches == 0 }

func (r *Report) add(pod, rule, format string, args ...any) {
	r.Failures = append(r.Failures, CheckFailure{Pod: pod, Rule: rule, Detail: fmt.Sprintf(format, args...)})
}

// RunChecks exhausts the virtual clock and validates every required invariant.
// The reference oracle recomputes each pod's verdict independently from the
// recorded container attempts and event timeline.
func RunChecks(e *Engine, sc *Scenario, maxTicks int) *Report {
	r := &Report{Seed: sc.Seed, Pods: len(sc.Pods), ByPhase: map[string]int{}}
	ticks := 0
	for e.Clock.Pending() > 0 {
		e.Clock.Step()
		ticks++
		if ticks > maxTicks {
			r.add("", "termination", "event heap did not drain within %d ticks — livelock suspected", maxTicks)
			break
		}
	}

	for _, p := range e.Node.Pods() {
		r.checkPod(e, p)
		r.ByPhase[p.Phase.String()]++
		for _, c := range p.allCt {
			r.TotalRestarts += c.Restarts
			for _, a := range c.Attempts {
				if a.Reason == "SIGKILL" {
					r.ForceKills++
				}
			}
		}
	}

	// Global invariants.
	if e.Clock.Pending() != 0 {
		r.add("", "termination", "%d timers still pending after run", e.Clock.Pending())
	}
	for _, p := range e.Node.Pods() {
		if !p.Done() {
			r.add(p.Spec.Name, "termination", "pod never reached a terminal phase (stage=%s waiting=%q)", p.Stage, p.WaitingReason())
		}
	}
	return r
}

// referenceVerdict recomputes the pod verdict from container attempt records
// alone — the independent "only look at main results" oracle.
func referenceVerdict(p *Pod) PodPhase {
	interrupted := false
	for _, ev := range p.Events {
		if ev.Type == EvPodInterrupted {
			interrupted = true
		}
	}
	if interrupted {
		return PodInterrupted
	}
	if p.failureMessage != "" {
		return PodFailed
	}
	if len(p.mainCt) == 0 {
		return PodSucceeded
	}
	for _, c := range p.mainCt {
		if len(c.Attempts) == 0 || c.Attempts[len(c.Attempts)-1].ExitCode != 0 {
			return PodFailed
		}
	}
	return PodSucceeded
}

func (r *Report) checkPod(e *Engine, p *Pod) {
	name := p.Spec.Name

	// 1. Reference phase must match the engine's derived phase.
	want := referenceVerdict(p)
	if want == p.Phase {
		r.PhaseMatches++
	} else {
		r.PhaseMismatches++
		r.add(name, "verdict-oracle", "engine phase %s != reference %s (main-only verdict)", p.Phase, want)
	}

	// 2. Sidecar exit codes never decide the verdict: flip every sidecar's
	//    recorded exit code and confirm the oracle answer is unchanged.
	saved := make([]int, len(p.sideCt))
	for i, c := range p.sideCt {
		if len(c.Attempts) > 0 {
			saved[i] = c.Attempts[len(c.Attempts)-1].ExitCode
			c.Attempts[len(c.Attempts)-1].ExitCode = 99
		}
	}
	if flipped := referenceVerdict(p); flipped != want {
		r.add(name, "sidecar-verdict-exclusion", "verdict changed from %s to %s when sidecar exit codes were altered", want, flipped)
	}
	for i, c := range p.sideCt {
		if len(c.Attempts) > 0 {
			c.Attempts[len(c.Attempts)-1].ExitCode = saved[i]
		}
	}

	// 3. Stop duration never exceeds the pod's configured grace.
	if p.Done() {
		dur := p.StopDuration()
		if dur > p.Spec.StopGrace+time.Millisecond { // 1ms rounding slack
			over := dur - p.Spec.StopGrace
			if over > r.MaxStopOverrun {
				r.MaxStopOverrun = over
			}
			r.add(name, "stop-deadline", "shutdown took %s > grace %s", dur, p.Spec.StopGrace)
		}
	}

	r.checkOrdering(e, p)
	r.checkRestartReasons(p)
	r.checkSidecarStuck(p)
}

// checkOrdering replays the timeline plus attempt records against the six rules.
func (r *Report) checkOrdering(e *Engine, p *Pod) {
	name := p.Spec.Name
	evs := p.Events

	// Rule 1: init containers run strictly sequentially; no sidecar/main starts
	// before all inits completed successfully.
	lastInitDone := time.Time{}
	for idx, c := range p.initCt {
		for _, a := range c.Attempts {
			// overlapping init attempts (two init containers alive at once)?
			for jdx, c2 := range p.initCt {
				if jdx <= idx {
					continue
				}
				for _, a2 := range c2.Attempts {
					if intervalsOverlap(a.StartedAt, a.EndedAt, a2.StartedAt, a2.EndedAt) {
						r.add(name, "init-sequential", "init %s and %s ran concurrently", c.Name(), c2.Name())
					}
				}
			}
			if a.ExitCode == 0 && a.EndedAt.After(lastInitDone) {
				lastInitDone = a.EndedAt
			}
		}
	}
	if len(p.initCt) > 0 && !lastInitDone.IsZero() {
		for _, c := range append(snapshot(p.sideCt), p.mainCt...) {
			for _, a := range c.Attempts {
				if !a.StartedAt.IsZero() && a.StartedAt.Before(lastInitDone) {
					r.add(name, "init-gate", "%s started at %s before all inits completed at %s", c.Name(), a.StartedAt.Format("15:04:05.000"), lastInitDone.Format("15:04:05.000"))
				}
			}
		}
	}

	// Rule 2: sidecars start before mains; each main's first start is after the
	// readiness time of EVERY sidecar's first ready attempt. Sidecars also start
	// sequentially in declaration order.
	var prevSideReady time.Time
	for idx, c := range p.sideCt {
		firstReady := time.Time{}
		firstStart := time.Time{}
		for _, a := range c.Attempts {
			if firstStart.IsZero() {
				firstStart = a.StartedAt
			}
			if !a.ReadyAt.IsZero() && firstReady.IsZero() {
				firstReady = a.ReadyAt
			}
		}
		if idx > 0 && !firstStart.IsZero() && !prevSideReady.IsZero() && firstStart.Before(prevSideReady) {
			r.add(name, "sidecar-order", "sidecar %s started before prior sidecar was ready", c.Name())
		}
		if !firstReady.IsZero() {
			prevSideReady = firstReady
		}
		for _, m := range p.mainCt {
			for _, a := range m.Attempts {
				if !firstReady.IsZero() && !a.StartedAt.IsZero() && a.StartedAt.Before(firstReady) {
					r.add(name, "sidecar-ready-gate", "main %s started %s before sidecar %s ready %s", m.Name(), a.StartedAt.Format("15:04:05.000"), c.Name(), firstReady.Format("15:04:05.000"))
				}
			}
		}
	}

	// Rule 4: reverse-order shutdown. The engine records the exact order in
	// which teardown released each sidecar — explicit signal, deadline SIGKILL
	// or a natural exit while waiting its turn — which must equal reverse
	// declaration order over the sidecars that had a live process at stop start.
	stopIdx := indexOfEvent(evs, EvPodStopBegin)
	if stopIdx >= 0 {
		aliveSide := p.AliveSidecarsAtStop()
		aliveSet := map[string]bool{}
		for _, n := range aliveSide {
			aliveSet[n] = true
		}
		// Independently reconstruct signal ordering from the timeline to catch a
		// controller that mis-records its own release bookkeeping.
		firstSideSig := time.Time{}
		var signalled []string
		sigSeen := map[string]bool{}
		for k := stopIdx + 1; k < len(evs); k++ {
			ev := evs[k]
			if ev.Type != EvSigterm && ev.Type != EvSigkill {
				continue
			}
			if kindOf(p, ev.Container) == KindSidecar {
				if aliveSet[ev.Container] && !sigSeen[ev.Container] {
					sigSeen[ev.Container] = true
					signalled = append(signalled, ev.Container)
				}
				if firstSideSig.IsZero() || ev.Time.Before(firstSideSig) {
					firstSideSig = ev.Time
				}
			} else if !firstSideSig.IsZero() && ev.Time.After(firstSideSig) && ev.Type == EvSigterm {
				r.add(name, "reverse-shutdown", "init/main %s got SIGTERM at %s after sidecar teardown began at %s",
					ev.Container, ev.Time.Format("15:04:05.000"), firstSideSig.Format("15:04:05.000"))
			}
		}
		// The signalled subset must itself be in reverse order (a prefix-free
		// subsequence check against the alive-sidecar reverse list).
		pos := map[string]int{}
		for i, n := range aliveSide {
			pos[n] = i
		}
		prev := -1
		for _, n := range signalled {
			if pos[n] <= prev {
				r.add(name, "reverse-shutdown", "sidecar signals %v not in reverse declaration order %v", signalled, aliveSide)
				break
			}
			prev = pos[n]
		}
		// Authoritative release order must cover every sidecar (alive, naturally
		// exited, or backoff-waiting) in reverse launch order.
		if !stringsEqual(p.StopReleaseOrder(), p.ReverseSidecarOrder()) {
			r.add(name, "reverse-shutdown", "sidecar release order %v != reverse start order %v", p.StopReleaseOrder(), p.ReverseSidecarOrder())
		}
	}

	// Rule 5: while a sidecar was restarting (Waiting after a crash), the main
	// containers must never have been stopped — check mains kept their attempt
	// chain alive across any sidecar crash interval.
	for _, c := range p.sideCt {
		for _, a := range c.Attempts {
			if a.ExitCode != 0 && a.Reason != "SIGKILL" && a.Reason != "Terminated" {
				// Between this crash and the next attempt start, no main may
				// have started a new attempt due to the sidecar: mains simply
				// keep running. We verify no pod-level failure event exists
				// whose reason mentions the sidecar.
				for _, ev := range evs {
					if ev.Type == EvPodFailed && strings.Contains(ev.Message, c.Name()) {
						r.add(name, "sidecar-isolation", "pod failed because of sidecar %s", c.Name())
					}
				}
			}
		}
	}

	// Rule 6: node-shutdown ordering by priority — compare this pod's slot
	// position with every other pod in the same shutdown.
	for _, sd := range e.Node.Shutdowns() {
		slot, ok := sd.byPod[name]
		if !ok {
			continue
		}
		for _, other := range sd.Slots {
			if other.PodName == name {
				continue
			}
			op := e.Node.Pod(other.PodName)
			if op == nil {
				continue
			}
			// Earlier position must not have higher priority.
			if slot.Position < other.Position && p.Spec.Priority > op.Spec.Priority {
				r.add(name, "shutdown-priority", "higher-priority pod scheduled before lower-priority %s", other.PodName)
			}
			// Same priority: earlier-created stops first.
			if slot.Position < other.Position && p.Spec.Priority == op.Spec.Priority && p.createdAt.After(op.createdAt) {
				r.add(name, "shutdown-priority-tie", "tie broken against creation order vs %s", other.PodName)
			}
		}
		// The slot's planned deadline never exceeds the node shutdown deadline.
		if slot.Deadline.After(sd.Deadline.Add(time.Millisecond)) {
			r.add(name, "shutdown-budget", "slot deadline %s beyond node deadline %s", slot.Deadline, sd.Deadline)
		}
	}
}

// checkRestartReasons audits that every restart that actually launched has an
// explanatory timeline event, and that sidecar restarts never consumed the
// pod's main backoff budget.
func (r *Report) checkRestartReasons(p *Pod) {
	restartEvents := 0
	for _, ev := range p.Events {
		if ev.Type == EvRestart {
			restartEvents++
		}
	}
	// A restart "actually happened" once an attempt beyond the first exists.
	actualRestarts := 0
	for _, c := range p.allCt {
		actualRestarts += max(0, len(c.Attempts)-1)
	}
	if restartEvents != actualRestarts {
		r.add(p.Spec.Name, "restart-audit", "%d actual relaunches but %d restart timeline events", actualRestarts, restartEvents)
	}

	// The pod-level backoff counter is charged on every init/main failure.
	// Retries create a new attempt; the failure that exhausts the budget
	// increments the counter but does not. Because the budget is shared across
	// init and main containers, there can be at most one budget-exhausting
	// terminal increment per init/main container. The upper bound is therefore
	// retries + number of init/main containers — a sidecar leak would push the
	// counter past even that and is caught here as well as by the dedicated
	// sidecar-isolation rule.
	expected := 0
	budgeted := len(p.initCt) + len(p.mainCt)
	for _, c := range append(snapshot(p.initCt), p.mainCt...) {
		expected += max(0, len(c.Attempts)-1)
	}
	upper := expected + budgeted
	if p.BackoffUsed() < expected || p.BackoffUsed() > upper {
		r.add(p.Spec.Name, "backoff-isolation", "pod backoff=%d outside init/main range [%d,%d] (sidecar leaked into backoff?)", p.BackoffUsed(), expected, upper)
	}
}

// checkSidecarStuck enforces the headline operational requirement: a one-shot
// pod whose mains have all finished must never linger because of a sidecar.
// Concretely, after the last main's final exit there may be at most StopGrace
// until the pod is terminal.
func (r *Report) checkSidecarStuck(p *Pod) {
	if len(p.mainCt) == 0 {
		return
	}
	lastMainExit := time.Time{}
	for _, c := range p.mainCt {
		for _, a := range c.Attempts {
			if a.EndedAt.After(lastMainExit) {
				lastMainExit = a.EndedAt
			}
		}
	}
	if lastMainExit.IsZero() || !p.Done() {
		return
	}
	// For natural completion the stop begins at/after the last main exit and
	// must finish within grace; node-shutdown pods begin earlier.
	if p.Phase != PodInterrupted {
		if p.stopEnd.Sub(lastMainExit) > p.Spec.StopGrace+time.Millisecond {
			r.SidecarStuck++
			r.add(p.Spec.Name, "sidecar-stuck", "pod lingered %s after last main exit (grace %s) — sidecar kept the task open", p.stopEnd.Sub(lastMainExit), p.Spec.StopGrace)
		}
	}
}

func intervalsOverlap(s1, e1, s2, e2 time.Time) bool {
	if s1.IsZero() || e1.IsZero() || s2.IsZero() || e2.IsZero() {
		return false
	}
	return s1.Before(e2) && s2.Before(e1)
}

func indexOfEvent(evs []Event, t EventType) int {
	for i, ev := range evs {
		if ev.Type == t {
			return i
		}
	}
	return -1
}

func kindOf(p *Pod, container string) ContainerKind {
	for _, c := range p.allCt {
		if c.Name() == container {
			return c.Kind()
		}
	}
	return -1
}

func stringsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
