package sim

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// PodStage is the internal controller stage driving the state machine.
type PodStage int

const (
	StageInit PodStage = iota
	StageSidecars
	StageApp
	StageStopping
	StageDone
)

func (s PodStage) String() string {
	switch s {
	case StageInit:
		return "init"
	case StageSidecars:
		return "sidecars-starting"
	case StageApp:
		return "app-running"
	case StageStopping:
		return "stopping"
	default:
		return "done"
	}
}

// Pod is one container group: spec + live controller state.
type Pod struct {
	Spec    PodSpec
	Phase   PodPhase
	Stage   PodStage
	Node    *Node
	clock   *Clock
	rng     *rand.Rand
	initCt  []*Container
	sideCt  []*Container
	mainCt  []*Container
	allCt   []*Container
	initIdx int
	sideIdx int // next sidecar to launch (sequential, gated on readiness)
	backoff int // init/main failure count (backoffLimit budget)
	// mainDone tracks per-main completion for the "all mains exited" verdict.
	// aliveAtStop snapshots which sidecars had a live process when teardown
	// began, in reverse declaration order. It is the authoritative evidence for
	// the reverse-shutdown audit (backoff-waiting sidecars have no process and
	// are correctly absent).
	aliveAtStop []string
	// stopReleaseOrder records sidecars in the exact order teardown released
	// them: either an explicit signal/SIGKILL or a natural exit while waiting
	// for its turn. This is the order the audit compares against.
	stopReleaseOrder []string

	createdAt  time.Time
	stopStart  time.Time
	stopEnd    time.Time
	stopDead   time.Time
	stopTimer  *Timer
	stopReason string // "completed" | "stop" | "node-shutdown"
	stopping   bool
	finalized  bool
	// failureSummary is set when the pod fails its backoff budget.
	failureMessage string
	Events         []Event
	// Shutdown slot info, populated when the node includes this pod in a plan.
	ShutdownSlot string
}

func newPod(spec PodSpec, node *Node, clock *Clock, seed uint64, now time.Time) *Pod {
	p := &Pod{
		Spec:      spec,
		Phase:     PodPending,
		Stage:     StageInit,
		Node:      node,
		clock:     clock,
		rng:       rand.New(rand.NewChaCha8(seedFrom(seed, 0))),
		createdAt: now,
	}
	for i, s := range spec.Init {
		p.initCt = append(p.initCt, p.wire(NewContainer(s, clock, rand.New(rand.NewChaCha8(seedFrom(seed, uint64(1+i)))))))
	}
	off := len(spec.Init)
	for i, s := range spec.Sidecars {
		p.sideCt = append(p.sideCt, p.wire(NewContainer(s, clock, rand.New(rand.NewChaCha8(seedFrom(seed, uint64(1+off+i)))))))
	}
	off += len(spec.Sidecars)
	for i, s := range spec.Mains {
		p.mainCt = append(p.mainCt, p.wire(NewContainer(s, clock, rand.New(rand.NewChaCha8(seedFrom(seed, uint64(1+off+i)))))))
	}
	p.allCt = append(append(append(p.allCt, p.initCt...), p.sideCt...), p.mainCt...)
	p.record(EvPodCreated, "", fmt.Sprintf("pod created, priority=%d, restartPolicy=%s, stopGrace=%s", spec.Priority, spec.RestartPolicy, spec.StopGrace))
	return p
}

func seedFrom(base uint64, n uint64) [32]byte {
	var b [32]byte
	x := base ^ (n*0x9E3779B97F4A7C15 + 0x632BE59BD9B4E019)
	for i := 0; i < 32; i++ {
		b[i] = byte(x >> ((i % 8) * 8))
	}
	return b
}

func (p *Pod) wire(c *Container) *Container {
	c.onExit = p.handleExit
	c.onReady = p.handleReady
	return c
}

func (p *Pod) record(t EventType, container, msg string) {
	p.Events = append(p.Events, Event{Time: p.clock.Now(), Type: t, Pod: p.Spec.Name, Container: container, Message: msg})
}

// start launches the first init container (pods always begin in Init stage).
func (p *Pod) start() {
	p.advanceInit()
}

// ---- Stage 1: init containers, strictly one at a time ----------------------

func (p *Pod) advanceInit() {
	if p.Stage != StageInit || p.stopping || p.finalized {
		return
	}
	if p.initIdx >= len(p.initCt) {
		p.enterSidecarStage()
		return
	}
	c := p.initCt[p.initIdx]
	p.record(EvInitStart, c.Name(), fmt.Sprintf("init container %d/%d starting", p.initIdx+1, len(p.initCt)))
	c.Launch()
}

// ---- Stage 2: sidecars, sequential + readiness gate ------------------------

func (p *Pod) enterSidecarStage() {
	p.Stage = StageSidecars
	if len(p.sideCt) == 0 {
		p.enterAppStage()
		return
	}
	p.launchNextSidecar()
}

func (p *Pod) launchNextSidecar() {
	if p.Stage != StageSidecars || p.stopping || p.finalized {
		return
	}
	if p.sideIdx >= len(p.sideCt) {
		p.enterAppStage()
		return
	}
	c := p.sideCt[p.sideIdx]
	p.record(EvSidecarStart, c.Name(), fmt.Sprintf("sidecar %d/%d starting (main containers blocked until it reports ready)", p.sideIdx+1, len(p.sideCt)))
	c.Launch()
}

func (p *Pod) enterAppStage() {
	p.Stage = StageApp
	p.Phase = PodRunning
	if len(p.mainCt) == 0 {
		// No main containers: nothing to run; complete immediately.
		p.beginStop("completed")
		return
	}
	for _, c := range p.mainCt {
		p.record(EvMainStart, c.Name(), "main container starting after sidecars ready")
		c.Launch()
	}
}

// ---- Backoff --------------------------------------------------------------

func backoffDelay(n int) time.Duration {
	// 1s, 2s, 4s, 8s ... capped at 60s of virtual time.
	d := time.Duration(1<<uint(min(n, 6))) * time.Second
	if d > 60*time.Second {
		d = 60 * time.Second
	}
	return d
}

func (p *Pod) scheduleBackoff(d time.Duration, fn func()) {
	p.clock.After(d, func() {
		if !p.stopping && !p.finalized {
			fn()
		}
	})
}

// ---- Container callbacks --------------------------------------------------

func (p *Pod) handleReady(c *Container) {
	if p.finalized || p.stopping {
		return
	}
	p.record(EvSidecarReady, c.Name(), "sidecar reported ready")
	if c.Kind() == KindSidecar && p.Stage == StageSidecars {
		// Only advance when the ready sidecar is the one currently gated on.
		if p.sideIdx < len(p.sideCt) && p.sideCt[p.sideIdx] == c {
			p.sideIdx++
			p.launchNextSidecar()
		}
	}
}

func (p *Pod) handleExit(c *Container, exitCode int, reason string) {
	if p.finalized {
		return
	}
	switch c.Kind() {
	case KindInit:
		p.onInitExit(c, exitCode, reason)
	case KindSidecar:
		p.onSidecarExit(c, exitCode, reason)
	default:
		p.onMainExit(c, exitCode, reason)
	}
}

func (p *Pod) onInitExit(c *Container, exitCode int, reason string) {
	if p.stopping {
		p.progressStop()
		return
	}
	if exitCode == 0 {
		p.record(EvInitDone, c.Name(), "init container completed")
		p.initIdx++
		p.advanceInit()
		return
	}
	p.record(EvInitFailed, c.Name(), fmt.Sprintf("init failed: %s exit=%d", reason, exitCode))
	if p.backoff >= p.Spec.BackoffLimit {
		p.failPod(fmt.Sprintf("init %s exceeded backoff limit (%d): %s", c.Name(), p.Spec.BackoffLimit, reason))
		return
	}
	p.backoff++
	d := backoffDelay(p.backoff)
	p.record(EvBackoff, c.Name(), fmt.Sprintf("backoff %s before retrying init (attempt %d)", d, c.AttemptNo+1))
	p.scheduleBackoff(d, func() {
		p.record(EvRestart, c.Name(), fmt.Sprintf("retrying init %s (attempt %d)", c.Name(), c.AttemptNo+1))
		p.record(EvInitStart, c.Name(), fmt.Sprintf("retrying init %s (attempt %d)", c.Name(), c.AttemptNo+1))
		c.Launch()
	})
}

func (p *Pod) onSidecarExit(c *Container, exitCode int, reason string) {
	// During teardown every sidecar exit — SIGTERM linger, deadline SIGKILL or
	// a spontaneous crash landing in the stop window — advances shutdown. It
	// must never schedule a restart, otherwise the pod can never finalize.
	if p.stopping {
		p.record(EvSidecarCrashed, c.Name(), fmt.Sprintf("sidecar exited during shutdown: %s exit=%d", reason, exitCode))
		p.progressStop()
		return
	}
	p.record(EvSidecarCrashed, c.Name(), fmt.Sprintf("sidecar exited: %s exit=%d (sidecar-only restart, main containers unaffected)", reason, exitCode))
	// Sidecars have an independent, unlimited restart budget: a sidecar crash
	// never fails the pod and never touches the main backoff counter. The
	// restart counter only advances when the relaunch actually fires, so a
	// shutdown cancelling a pending backoff does not invent a restart.
	d := backoffDelay(c.Restarts + 1)
	p.record(EvBackoff, c.Name(), fmt.Sprintf("sidecar backoff %s before restart", d))
	p.scheduleBackoff(d, func() {
		c.Restarts++
		p.record(EvRestart, c.Name(), "restarting sidecar only")
		c.Launch()
	})
}

func (p *Pod) shouldRestartMain(exitCode int) bool {
	// A clean success is a permanent completion under every policy, including
	// Always: a one-shot Job that exits 0 must finish, not restart forever.
	// Always only differs from OnFailure by additionally restarting containers
	// that are still wanted (here all mains are finite one-shot tasks).
	if exitCode == 0 {
		return false
	}
	switch p.Spec.RestartPolicy {
	case RestartNever:
		return false
	default: // OnFailure and Always both retry a non-zero exit
		return true
	}
}

func (p *Pod) onMainExit(c *Container, exitCode int, reason string) {
	p.record(EvMainExited, c.Name(), fmt.Sprintf("main exited: %s exit=%d", reason, exitCode))
	if p.stopping {
		p.progressStop()
		return
	}
	if p.shouldRestartMain(exitCode) {
		if p.backoff >= p.Spec.BackoffLimit {
			p.failPod(fmt.Sprintf("main %s exceeded backoff limit (%d): %s", c.Name(), p.Spec.BackoffLimit, reason))
			return
		}
		p.backoff++
		d := backoffDelay(p.backoff)
		p.record(EvBackoff, c.Name(), fmt.Sprintf("backoff %s before main restart (restarts so far=%d)", d, c.Restarts))
		p.scheduleBackoff(d, func() {
			c.Restarts++
			p.record(EvRestart, c.Name(), "restarting main container")
			p.record(EvMainStart, c.Name(), "main container restarting")
			c.Launch()
		})
		return
	}
	// This main is done for good. Once every main has terminated, tear the
	// sidecars down and derive the verdict from main exit codes only.
	if p.allMainsDone() {
		p.beginStop("completed")
	}
}

func (p *Pod) allMainsDone() bool {
	for _, c := range p.mainCt {
		if c.Alive() {
			return false
		}
		// A main currently waiting on a backoff timer is not done.
		if c.State == CtWaiting && c.AttemptNo > 0 && p.pendingMainRestart(c) {
			return false
		}
	}
	return true
}

// pendingMainRestart tells whether c has an in-flight backoff restart. We track
// this implicitly: mains that are Waiting, have run before, and are not
// permanently finished. The pod only reaches completion through onMainExit when
// the policy says no restart, so a Waiting main after that path means backoff.
func (p *Pod) pendingMainRestart(c *Container) bool {
	if c.State != CtWaiting || c.AttemptNo == 0 {
		return false
	}
	// Backoff is pending exactly when the last attempt ended non-zero under a
	// policy that restarts it, and the backoff budget was not exhausted.
	last := c.Attempts[len(c.Attempts)-1]
	return last.ExitCode != 0 && p.Spec.RestartPolicy != RestartNever
}

func (p *Pod) failPod(message string) {
	p.failureMessage = message
	p.record(EvPodFailed, "", message)
	p.beginStop("failed")
}

// ---- Stage 4: reverse-order shutdown with an overall deadline --------------

// BeginStop starts pod teardown. reason is "completed", "stop" or
// "node-shutdown" ("failed" maps to completed-style teardown with a verdict).
func (p *Pod) beginStop(reason string) {
	if p.stopping || p.finalized {
		return
	}
	p.stopping = true
	p.Stage = StageStopping
	p.stopReason = reason
	p.stopStart = p.clock.Now()
	p.stopDead = p.stopStart.Add(p.Spec.StopGrace)
	p.Phase = PodRunning // still terminating; final phase set at finalize
	p.record(EvPodStopBegin, "", fmt.Sprintf("shutdown started, reason=%s, hard deadline=%s (in %s)", reason, p.stopDead.Format("15:04:05.000"), p.Spec.StopGrace))
	for i := len(p.sideCt) - 1; i >= 0; i-- {
		if p.sideCt[i].Alive() {
			p.aliveAtStop = append(p.aliveAtStop, p.sideCt[i].Name())
		}
	}
	// Overall deadline: force-kill everything still alive at the cap.
	p.stopTimer = p.clock.At(p.stopDead, p.onStopDeadline)
	p.progressStop()
}

func (p *Pod) onStopDeadline() {
	if p.finalized {
		return
	}
	p.stopTimer = nil
	p.record(EvSigkill, "", fmt.Sprintf("stop grace %s exhausted — force killing all remaining containers", p.Spec.StopGrace))
	for _, c := range p.allCt {
		p.ForceKillContainer(c, "SIGKILL: pod stop grace exhausted")
	}
	p.progressStop()
}

// progressStop runs the next bit of teardown: SIGTERM all alive init/main
// containers in parallel, wait, then stop sidecars in reverse launch order.
func (p *Pod) progressStop() {
	if p.finalized {
		return
	}
	// Phase A: init + main containers must all be gone first.
	for _, c := range append(snapshot(p.initCt), p.mainCt...) {
		if c.Alive() {
			p.record(EvSigterm, c.Name(), "SIGTERM (main/init stopped before sidecars)")
			c.SendStop()
			return // wait for its exit callback to re-enter progressStop
		}
	}
	// Phase B: sidecars in reverse order of launch. A sidecar that already
	// exited on its own (or sits in backoff with no process) is recorded as
	// released in its proper reverse position; an alive one is signalled and we
	// wait for its exit callback to re-enter this method.
	for i := len(p.sideCt) - 1; i >= 0; i-- {
		c := p.sideCt[i]
		if !p.sidecarReleased(c) {
			if c.Alive() {
				p.markSidecarReleased(c)
				p.record(EvSidecarStop, c.Name(), fmt.Sprintf("stopping sidecar in reverse order (position %d of %d)", len(p.sideCt)-i, len(p.sideCt)))
				p.record(EvSigterm, c.Name(), "SIGTERM sidecar")
				c.SendStop()
				return
			}
			// No process (natural exit during shutdown, or crash-backoff): it
			// still occupies this reverse position, so record the ordering.
			p.markSidecarReleased(c)
			p.record(EvSidecarStop, c.Name(), fmt.Sprintf("sidecar already exited; released at reverse position %d of %d", len(p.sideCt)-i, len(p.sideCt)))
		}
	}
	p.finalizeStop()
}

func (p *Pod) sidecarReleased(c *Container) bool {
	for _, n := range p.stopReleaseOrder {
		if n == c.Name() {
			return true
		}
	}
	return false
}

func (p *Pod) markSidecarReleased(c *Container) {
	if !p.sidecarReleased(c) {
		p.stopReleaseOrder = append(p.stopReleaseOrder, c.Name())
	}
}

func snapshot(in []*Container) []*Container {
	out := make([]*Container, len(in))
	copy(out, in)
	return out
}

// ForceKillContainer kills one container and records the SIGKILL timeline
// event, so reverse-order audits can see deadline-driven kills. All force kills
// inside the node agent must go through this wrapper rather than calling
// Container.ForceKill directly.
func (p *Pod) ForceKillContainer(c *Container, why string) {
	if !c.Alive() {
		return
	}
	p.record(EvSigkill, c.Name(), why)
	c.ForceKill()
}

// ForceStopNextStage enforces the reverse teardown order even when a deadline
// leaves no time for graceful shutdown: it force-kills only the containers the
// current phase is responsible for (init/main first, then sidecars one at a
// time in reverse order), re-entering the state machine after each kill. It
// returns true while teardown remains in progress, false once finalized.
func (p *Pod) ForceStopNextStage(why string) bool {
	if p.finalized {
		return false
	}
	if !p.stopping {
		p.beginStop("node-shutdown")
	}
	// Phase A: any alive init/main container is killed first, one callback at a
	// time. The exit callback re-enters progressStop / this method.
	for _, c := range append(snapshot(p.initCt), p.mainCt...) {
		if c.Alive() {
			p.ForceKillContainer(c, why)
			return !p.finalized
		}
	}
	// Phase B: sidecars strictly in reverse launch order.
	for i := len(p.sideCt) - 1; i >= 0; i-- {
		c := p.sideCt[i]
		if !p.sidecarReleased(c) {
			p.markSidecarReleased(c)
			if c.Alive() {
				p.ForceKillContainer(c, why)
				return !p.finalized
			}
		}
	}
	if !p.finalized {
		p.finalizeStop()
	}
	return false
}

// StopReleaseOrder returns sidecars in the exact order teardown released them.
func (p *Pod) StopReleaseOrder() []string {
	out := make([]string, len(p.stopReleaseOrder))
	copy(out, p.stopReleaseOrder)
	return out
}

func (p *Pod) finalizeStop() {
	if p.finalized {
		return
	}
	p.finalized = true
	p.Stage = StageDone
	p.stopEnd = p.clock.Now()
	if p.stopTimer != nil {
		p.clock.Cancel(p.stopTimer)
		p.stopTimer = nil
	}
	stopDur := p.stopEnd.Sub(p.stopStart)

	// Verdict rules:
	//  - node shutdown / external stop -> Interrupted, regardless of codes
	//  - otherwise a one-shot job succeeds iff EVERY main exited 0 on its last
	//    attempt; sidecar exit codes never count
	switch p.stopReason {
	case "node-shutdown", "stop":
		p.Phase = PodInterrupted
		p.record(EvPodInterrupted, "", fmt.Sprintf("pod interrupted by %s, shutdown took %s (cap %s)", p.stopReason, stopDur, p.Spec.StopGrace))
	default:
		if p.mainsSucceeded() {
			p.Phase = PodSucceeded
			p.record(EvPodSucceeded, "", fmt.Sprintf("all main containers succeeded; sidecar exit codes ignored; shutdown took %s (cap %s)", stopDur, p.Spec.StopGrace))
		} else {
			p.Phase = PodFailed
			msg := p.failureMessage
			if msg == "" {
				msg = "one or more main containers ended with non-zero exit"
			}
			p.record(EvPodFailed, "", fmt.Sprintf("%s; shutdown took %s (cap %s)", msg, stopDur, p.Spec.StopGrace))
		}
	}
	// Notify the node so an active shutdown can start the next planned pod.
	if p.Node != nil {
		p.Node.podDone(p)
	}
}

func (p *Pod) mainsSucceeded() bool {
	if len(p.mainCt) == 0 {
		return p.failureMessage == ""
	}
	for _, c := range p.mainCt {
		if len(c.Attempts) == 0 || c.Attempts[len(c.Attempts)-1].ExitCode != 0 {
			return false
		}
	}
	return true
}

// RequestStop is the external API (manual stop / node shutdown planning calls
// this through the node).
func (p *Pod) RequestStop(reason string) {
	p.beginStop(reason)
}

// ---- Read-model helpers used by the web layer -----------------------------

func (p *Pod) Done() bool { return p.finalized }

func (p *Pod) AllContainers() []*Container { return p.allCt }
func (p *Pod) BackoffUsed() int            { return p.backoff }
func (p *Pod) FailureMessage() string      { return p.failureMessage }
func (p *Pod) StopReason() string          { return p.stopReason }
func (p *Pod) CreatedAt() time.Time        { return p.createdAt }
func (p *Pod) StopStart() time.Time        { return p.stopStart }
func (p *Pod) StopEnd() time.Time          { return p.stopEnd }

// WaitingReason explains in one sentence why the pod cannot make progress right
// now; empty when nothing is blocking it.
func (p *Pod) WaitingReason() string {
	switch {
	case p.finalized:
		return ""
	case p.Stage == StageInit:
		c := p.initCt[min(p.initIdx, len(p.initCt)-1)]
		if p.initIdx >= len(p.initCt) {
			return ""
		}
		switch c.State {
		case CtWaiting:
			return fmt.Sprintf("waiting init %s: backoff before retry", c.Name())
		case CtStarting:
			return fmt.Sprintf("waiting init %s: starting (container %d/%d, later init and app containers blocked)", c.Name(), p.initIdx+1, len(p.initCt))
		default:
			return fmt.Sprintf("waiting init %s to finish (init containers run one at a time)", c.Name())
		}
	case p.Stage == StageSidecars:
		if p.sideIdx >= len(p.sideCt) {
			return ""
		}
		c := p.sideCt[p.sideIdx]
		switch c.State {
		case CtWaiting:
			return fmt.Sprintf("sidecar %s restarting after crash — main containers blocked until it is ready again", c.Name())
		case CtStarting:
			return fmt.Sprintf("sidecar %s is starting but has not reported ready — main containers blocked", c.Name())
		case CtRunning:
			return fmt.Sprintf("sidecar %s running but not ready yet — main containers blocked on readiness gate", c.Name())
		default:
			return fmt.Sprintf("waiting sidecar %s ready", c.Name())
		}
	case p.Stage == StageApp:
		var stuck []string
		for _, c := range p.mainCt {
			if c.State == CtWaiting {
				stuck = append(stuck, c.Name())
			}
		}
		if len(stuck) > 0 {
			return fmt.Sprintf("main containers %v in crash-backoff", stuck)
		}
		for _, c := range p.sideCt {
			if c.State != CtReady && c.State != CtTerminated {
				if c.State == CtWaiting {
					return fmt.Sprintf("sidecar %s restarting after mid-run crash; main containers keep running", c.Name())
				}
				return fmt.Sprintf("sidecar %s not ready (%s); main containers keep running", c.Name(), c.State)
			}
		}
		return ""
	case p.Stage == StageStopping:
		remaining := p.stopDead.Sub(p.clock.Now())
		if remaining < 0 {
			remaining = 0
		}
		return fmt.Sprintf("shutting down (hard deadline in %s); reverse order: mains/init first, then sidecars", remaining.Round(time.Millisecond))
	}
	return ""
}

// StatusContribution is one line of the "how the phase is derived" panel.
type StatusContribution struct {
	Source string
	State  string
	Counts string
}

func (p *Pod) StatusContributions() []StatusContribution {
	var out []StatusContribution
	for _, c := range p.initCt {
		out = append(out, StatusContribution{"init/" + c.Name(), c.State.String(), p.attemptSummary(c)})
	}
	for _, c := range p.sideCt {
		out = append(out, StatusContribution{"sidecar/" + c.Name(), c.State.String(), p.attemptSummary(c) + " [exit code excluded from verdict]"})
	}
	for _, c := range p.mainCt {
		out = append(out, StatusContribution{"main/" + c.Name(), c.State.String(), p.attemptSummary(c)})
	}
	return out
}

func (p *Pod) attemptSummary(c *Container) string {
	if len(c.Attempts) == 0 {
		return "no attempts yet"
	}
	last := c.Attempts[len(c.Attempts)-1]
	return fmt.Sprintf("attempts=%d restarts=%d lastExit=%d (%s)", c.AttemptNo, c.Restarts, last.ExitCode, last.Reason)
}

func (p *Pod) AliveSidecarsAtStop() []string {
	out := make([]string, len(p.aliveAtStop))
	copy(out, p.aliveAtStop)
	return out
}

// ReverseSidecarOrder is every sidecar name in reverse launch order. Teardown
// must release each sidecar in exactly this sequence, whether it had a live
// process at stop start or had already exited / was waiting in backoff.
func (p *Pod) ReverseSidecarOrder() []string {
	out := make([]string, 0, len(p.sideCt))
	for i := len(p.sideCt) - 1; i >= 0; i-- {
		out = append(out, p.sideCt[i].Name())
	}
	return out
}

func (p *Pod) StopDuration() time.Duration {
	if !p.finalized {
		return 0
	}
	return p.stopEnd.Sub(p.stopStart)
}
