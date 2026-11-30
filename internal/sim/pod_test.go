package sim

import (
	"testing"
	"time"
)

// TestSelfTestSeeds runs the full fixed-seed workload across several distinct
// seeds and asserts every ordering, verdict and deadline invariant.
func TestSelfTestSeeds(t *testing.T) {
	for _, seed := range []uint64{20261201, 42, 7, 99991, 20379986} {
		engine := NewEngine(seed)
		sc := GenerateScenario(seed, 120)
		LoadScenario(engine, sc)
		rep := RunChecks(engine, sc, 2_000_000)
		if !rep.OK() {
			for _, f := range rep.Failures {
				t.Errorf("seed %d pod %s rule %s: %s", seed, f.Pod, f.Rule, f.Detail)
			}
		}
		if rep.SidecarStuck != 0 {
			t.Errorf("seed %d: %d sidecar-stuck tasks, required 0", seed, rep.SidecarStuck)
		}
	}
}

// TestInitGate proves no sidecar/main container starts before all init
// containers have completed successfully.
func TestInitGate(t *testing.T) {
	engine := NewEngine(11)
	clock := engine.Clock
	spec := PodSpec{
		Name: "g", Priority: 1, RestartPolicy: RestartOnFailure, BackoffLimit: 3,
		StopGrace: 5 * time.Second, OneShot: true,
		Init: []ContainerSpec{
			{Name: "i0", Kind: KindInit, Behavior: Behavior{
				StartDelayMin: time.Second, StartDelayMax: time.Second,
				RunMin: time.Second, RunMax: time.Second, LingerMax: time.Second}},
			{Name: "i1", Kind: KindInit, Behavior: Behavior{
				StartDelayMin: time.Second, StartDelayMax: time.Second,
				RunMin: time.Second, RunMax: time.Second, LingerMax: time.Second}},
		},
		Sidecars: []ContainerSpec{{Name: "s0", Kind: KindSidecar, Behavior: Behavior{
			StartDelayMax: time.Second, ReadyDelayMax: time.Second, LingerMax: time.Second}}},
		Mains: []ContainerSpec{{Name: "m0", Kind: KindMain, Behavior: Behavior{
			StartDelayMax: time.Second, RunMin: 2 * time.Second, RunMax: 2 * time.Second,
			LingerMax: time.Second}}},
	}
	engine.AddPod(spec, 123)
	for clock.Pending() > 0 {
		clock.Step()
	}
	p := engine.Node.Pod("g")
	lastInit := p.initCt[1].Attempts[0].EndedAt
	for _, c := range append(snapshot(p.sideCt), p.mainCt...) {
		if c.Attempts[0].StartedAt.Before(lastInit) {
			t.Fatalf("%s started before init completed", c.Name())
		}
	}
	if p.Phase != PodSucceeded {
		t.Fatalf("expected Succeeded, got %s", p.Phase)
	}
}

// TestSidecarReadyGate proves the main container never launches until the
// sidecar reports ready, even when readiness is very slow.
func TestSidecarReadyGate(t *testing.T) {
	engine := NewEngine(22)
	clock := engine.Clock
	spec := PodSpec{
		Name: "g", Priority: 1, RestartPolicy: RestartNever, BackoffLimit: 2,
		StopGrace: 5 * time.Second, OneShot: true,
		Sidecars: []ContainerSpec{{Name: "s0", Kind: KindSidecar, Behavior: Behavior{
			StartDelayMin: time.Second, StartDelayMax: time.Second,
			ReadyDelayMin: 10 * time.Second, ReadyDelayMax: 10 * time.Second,
			LingerMax: time.Second}}},
		Mains: []ContainerSpec{{Name: "m0", Kind: KindMain, Behavior: Behavior{
			StartDelayMax: time.Second, RunMin: time.Second, RunMax: time.Second, LingerMax: time.Second}}},
	}
	engine.AddPod(spec, 456)
	// Advance to just before sidecar readiness; main must still be waiting.
	clock.RunUntil(BaseTime.Add(9 * time.Second))
	p := engine.Node.Pod("g")
	if p.mainCt[0].State != CtWaiting {
		t.Fatalf("main started before sidecar ready: %s", p.mainCt[0].State)
	}
	if p.WaitingReason() == "" {
		t.Fatal("expected a blocking waiting reason while sidecar is not ready")
	}
	for clock.Pending() > 0 {
		clock.Step()
	}
	ready := p.sideCt[0].Attempts[0].ReadyAt
	if p.mainCt[0].Attempts[0].StartedAt.Before(ready) {
		t.Fatal("main started before sidecar readiness")
	}
}

// TestSidecarCrashDoesNotFailPod crashes the sidecar repeatedly and proves the
// main container keeps running while the pod still succeeds on main's exit 0.
func TestSidecarCrashDoesNotFailPod(t *testing.T) {
	engine := NewEngine(33)
	clock := engine.Clock
	spec := PodSpec{
		Name: "g", Priority: 1, RestartPolicy: RestartNever, BackoffLimit: 1,
		StopGrace: 5 * time.Second, OneShot: true,
		Sidecars: []ContainerSpec{{Name: "s0", Kind: KindSidecar, Behavior: Behavior{
			StartDelayMax: 500 * time.Millisecond, ReadyDelayMax: 500 * time.Millisecond,
			RunMin: time.Second, RunMax: time.Second, CrashRate: 1, // always crashes
			LingerMax: time.Second}}},
		Mains: []ContainerSpec{{Name: "m0", Kind: KindMain, Behavior: Behavior{
			StartDelayMax: 500 * time.Millisecond, RunMin: 3 * time.Second, RunMax: 3 * time.Second,
			LingerMax: time.Second}}},
	}
	engine.AddPod(spec, 789)
	for clock.Pending() > 0 {
		clock.Step()
	}
	p := engine.Node.Pod("g")
	if p.Phase != PodSucceeded {
		t.Fatalf("sidecar crash must not fail the one-shot pod, got %s: %s", p.Phase, p.FailureMessage())
	}
	if p.sideCt[0].Restarts == 0 {
		t.Fatal("expected the sidecar to have restarted after crashes")
	}
	if p.BackoffUsed() != 0 {
		t.Fatalf("sidecar restarts leaked into pod backoff: %d", p.BackoffUsed())
	}
}

// TestStopGraceForceKill makes a main container ignore SIGTERM beyond the
// grace period and asserts the pod is force-killed within the cap.
func TestStopGraceForceKill(t *testing.T) {
	engine := NewEngine(44)
	clock := engine.Clock
	grace := 3 * time.Second
	spec := PodSpec{
		Name: "g", Priority: 1, RestartPolicy: RestartNever, BackoffLimit: 1,
		StopGrace: grace, OneShot: true,
		Sidecars: []ContainerSpec{{Name: "s0", Kind: KindSidecar, Behavior: Behavior{
			StartDelayMax: 500 * time.Millisecond, ReadyDelayMax: 500 * time.Millisecond,
			LingerMin: grace, LingerMax: grace}}},
		Mains: []ContainerSpec{{Name: "m0", Kind: KindMain, Behavior: Behavior{
			StartDelayMax: 500 * time.Millisecond,
			RunMin:        0, RunMax: 0, // runs until stopped
			LingerMin: 2 * grace, LingerMax: 2 * grace}}}, // never honors SIGTERM in time
	}
	engine.AddPod(spec, 321)
	clock.RunUntil(BaseTime.Add(5 * time.Second))
	engine.Node.Pod("g").RequestStop("stop")
	for clock.Pending() > 0 {
		clock.Step()
	}
	p := engine.Node.Pod("g")
	if p.StopDuration() > grace+time.Millisecond {
		t.Fatalf("stop took %s > grace %s", p.StopDuration(), grace)
	}
	if p.Phase != PodInterrupted {
		t.Fatalf("external stop must be Interrupted, got %s", p.Phase)
	}
}

// TestShutdownPriority builds pods at two priorities and asserts the low
// priority pod is stopped before the high priority one, with the high pod
// keeping its full grace reservation.
func TestShutdownPriority(t *testing.T) {
	engine := NewEngine(55)
	clock := engine.Clock
	mk := func(name string, prio int) PodSpec {
		return PodSpec{
			Name: name, Priority: prio, RestartPolicy: RestartNever, BackoffLimit: 1,
			StopGrace: 10 * time.Second, OneShot: true,
			Sidecars: []ContainerSpec{{Name: name + "-s", Kind: KindSidecar, Behavior: Behavior{
				StartDelayMax: 500 * time.Millisecond, ReadyDelayMax: 500 * time.Millisecond,
				LingerMax: 2 * time.Second}}},
			Mains: []ContainerSpec{{Name: name + "-m", Kind: KindMain, Behavior: Behavior{
				StartDelayMax: 500 * time.Millisecond, LingerMax: 2 * time.Second}}},
		}
	}
	engine.AddPod(mk("low", 1), 1)
	engine.AddPod(mk("high", 9), 2)
	clock.RunUntil(BaseTime.Add(3 * time.Second))
	engine.Shutdown(40 * time.Second)
	for clock.Pending() > 0 {
		clock.Step()
	}
	sd := engine.Node.Shutdowns()[0]
	if sd.Slots[0].PodName != "low" || sd.Slots[1].PodName != "high" {
		t.Fatalf("shutdown order wrong: %s then %s", sd.Slots[0].PodName, sd.Slots[1].PodName)
	}
	if sd.Slots[1].Budget != 10*time.Second {
		t.Fatalf("high-priority pod lost its grace reservation: %s", sd.Slots[1].Budget)
	}
}
