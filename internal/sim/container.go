package sim

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Container models one simulated process: start delay, readiness, spontaneous
// exit/crash, SIGTERM linger and SIGKILL. All timing goes through the virtual
// clock; a fresh draw from Behavior happens on every launch so retries differ.
type Container struct {
	Spec ContainerSpec

	State     ContainerState
	AttemptNo int
	// launchAt is when Launch() ran (process being born), even if the start
	// delay had not elapsed when the container was killed. StartedAt is only set
	// once the process actually reports running.
	launchAt  time.Time
	StartedAt time.Time
	ReadyAt   time.Time
	EndedAt   time.Time
	ExitCode  int
	Reason    string
	Attempts  []Attempt
	Restarts  int

	// Callbacks wired up by the pod controller.
	onExit  func(c *Container, exitCode int, reason string)
	onReady func(c *Container)

	// Active virtual timers; nil when not armed.
	tStart *Timer
	tReady *Timer
	tRun   *Timer
	tStop  *Timer

	clock *Clock
	rng   *rand.Rand
}

func NewContainer(spec ContainerSpec, clock *Clock, rng *rand.Rand) *Container {
	return &Container{Spec: spec, State: CtWaiting, clock: clock, rng: rng}
}

func (c *Container) Name() string        { return c.Spec.Name }
func (c *Container) Kind() ContainerKind { return c.Spec.Kind }
func (c *Container) Alive() bool {
	return c.State == CtStarting || c.State == CtRunning || c.State == CtReady
}

func randDur(rng *rand.Rand, min, max time.Duration) time.Duration {
	if max <= 0 {
		return min
	}
	if min >= max {
		return min
	}
	return min + time.Duration(rng.Int64N(int64(max-min)))
}

// Launch begins a new attempt. No-op unless Waiting/Terminated.
func (c *Container) Launch() {
	if c.Alive() {
		return
	}
	c.AttemptNo++
	b := c.Spec.Behavior
	startDelay := randDur(c.rng, b.StartDelayMin, b.StartDelayMax)
	c.State = CtStarting
	c.launchAt = c.clock.Now()
	c.StartedAt = time.Time{}
	c.ReadyAt = time.Time{}
	c.EndedAt = time.Time{}
	c.tStart = c.clock.After(startDelay, c.onStartTimer)
}

func (c *Container) onStartTimer() {
	if c.State != CtStarting {
		return // stopped while starting
	}
	c.tStart = nil
	b := c.Spec.Behavior
	if c.rng.Float64() < b.StartFailRate {
		// Process never came up: treat as immediate non-zero exit.
		c.terminate(128, "StartError")
		return
	}
	c.State = CtRunning
	c.StartedAt = c.clock.Now()
	if c.Kind() == KindSidecar {
		readyDelay := randDur(c.rng, b.ReadyDelayMin, b.ReadyDelayMax)
		c.tReady = c.clock.After(readyDelay, c.onReadyTimer)
	}
	// Schedule a spontaneous exit only for finite-run containers.
	if b.RunMax > 0 {
		runFor := randDur(c.rng, b.RunMin, b.RunMax)
		c.tRun = c.clock.After(runFor, c.onRunTimer)
	}
}

func (c *Container) onReadyTimer() {
	if c.State != CtRunning {
		return
	}
	c.tReady = nil
	c.State = CtReady
	c.ReadyAt = c.clock.Now()
	if c.onReady != nil {
		c.onReady(c)
	}
}

func (c *Container) onRunTimer() {
	if c.State != CtRunning && c.State != CtReady {
		return
	}
	c.tRun = nil
	b := c.Spec.Behavior
	if c.rng.Float64() < b.CrashRate {
		c.terminate(1, "Error")
		return
	}
	c.terminate(b.ExitCode, "Completed")
}

// SendStop delivers SIGTERM. A still-starting or running process lingers for a
// drawn duration then exits (143). Already-terminated containers ignore it.
func (c *Container) SendStop() {
	if !c.Alive() {
		return
	}
	b := c.Spec.Behavior
	c.clock.Cancel(c.tRun)
	c.tRun = nil
	c.clock.Cancel(c.tReady)
	c.tReady = nil
	// Starting containers have their start completion revoked; the process
	// still exists until it handles the signal after its linger period.
	c.clock.Cancel(c.tStart)
	c.tStart = nil
	if c.State == CtStarting {
		c.State = CtRunning // process exists but never became healthy
		c.StartedAt = c.clock.Now()
	}
	linger := randDur(c.rng, b.LingerMin, b.LingerMax)
	c.tStop = c.clock.After(linger, func() {
		c.tStop = nil
		c.terminate(143, "Terminated")
	})
}

// ForceKill is SIGKILL: immediate exit 137, overriding any pending signal.
func (c *Container) ForceKill() {
	if !c.Alive() {
		return
	}
	c.clock.Cancel(c.tStart)
	c.clock.Cancel(c.tReady)
	c.clock.Cancel(c.tRun)
	c.clock.Cancel(c.tStop)
	c.tStart, c.tReady, c.tRun, c.tStop = nil, nil, nil, nil
	c.terminate(137, "SIGKILL")
}

func (c *Container) terminate(exitCode int, reason string) {
	if c.State == CtTerminated {
		return
	}
	c.EndedAt = c.clock.Now()
	c.ExitCode = exitCode
	c.Reason = reason
	c.State = CtTerminated
	begin := c.StartedAt
	if begin.IsZero() {
		begin = c.launchAt // killed while still starting: show the launch anyway
	}
	c.Attempts = append(c.Attempts, Attempt{
		AttemptNo: c.AttemptNo,
		StartedAt: begin,
		ReadyAt:   c.ReadyAt,
		EndedAt:   c.EndedAt,
		ExitCode:  exitCode,
		Reason:    reason,
	})
	if c.onExit != nil {
		c.onExit(c, exitCode, reason)
	}
}

func (c *Container) String() string {
	return fmt.Sprintf("%s/%s", c.Kind(), c.Spec.Name)
}
