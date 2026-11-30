package sim

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Scenario is the generated workload: pod specs with arrival times plus
// scheduled node shutdowns.
type Scenario struct {
	Pods         []ScheduledPod
	Shutdowns    []ScheduledShutdown
	TotalHorizon time.Duration
	Seed         uint64
}

type ScheduledPod struct {
	At   time.Duration
	Spec PodSpec
	Seed uint64
}

type ScheduledShutdown struct {
	At     time.Duration
	Budget time.Duration
}

// GenerateScenario builds the self-test / demo workload. All randomness derives
// from seed, so every run with the same seed is bit-for-bit identical.
func GenerateScenario(seed uint64, podCount int) *Scenario {
	rng := rand.New(rand.NewChaCha8(seedBytes(seed, 0x51ED)))
	sc := &Scenario{Seed: seed}
	horizon := time.Duration(podCount) * 40 * time.Millisecond // virtual span scales with load
	if horizon < 6*time.Minute {
		horizon = 6 * time.Minute
	}
	sc.TotalHorizon = horizon

	policies := []RestartPolicy{RestartNever, RestartOnFailure, RestartAlways}
	policyWeights := []float64{0.3, 0.45, 0.25}

	for i := 0; i < podCount; i++ {
		name := fmt.Sprintf("pod-%03d", i)
		podSeed := seed ^ (uint64(i+1) * 0x100000001B3)

		nInit := rng.IntN(3)     // 0..2
		nSide := 1 + rng.IntN(3) // 1..3
		nMain := 1 + rng.IntN(2) // 1..2
		priority := rng.IntN(10) // 0..9
		policy := weightedPolicy(rng, policies, policyWeights)
		stopGrace := time.Duration(8+rng.IntN(23)) * time.Second // 8..30s
		backoff := 2 + rng.IntN(4)                               // 2..5

		spec := PodSpec{
			Name:          name,
			UID:           fmt.Sprintf("uid-%03d", i),
			Priority:      priority,
			RestartPolicy: policy,
			BackoffLimit:  backoff,
			StopGrace:     stopGrace,
			OneShot:       true,
		}
		for j := 0; j < nInit; j++ {
			spec.Init = append(spec.Init, ContainerSpec{
				Name:     fmt.Sprintf("%s-init-%d", name, j),
				Kind:     KindInit,
				Behavior: initBehavior(rng),
			})
		}
		for j := 0; j < nSide; j++ {
			spec.Sidecars = append(spec.Sidecars, ContainerSpec{
				Name:     fmt.Sprintf("%s-side-%d", name, j),
				Kind:     KindSidecar,
				Behavior: sidecarBehavior(rng),
			})
		}
		for j := 0; j < nMain; j++ {
			spec.Mains = append(spec.Mains, ContainerSpec{
				Name:     fmt.Sprintf("%s-main-%d", name, j),
				Kind:     KindMain,
				Behavior: mainBehavior(rng),
			})
		}
		arrival := time.Duration(float64(horizon) * 0.6 * rng.Float64())
		sc.Pods = append(sc.Pods, ScheduledPod{At: arrival, Spec: spec, Seed: podSeed})
	}

	// Four shutdowns across the run, with varied budgets. The last one is
	// deliberately generous: it sweeps every straggler so the run terminates.
	budgets := []time.Duration{90 * time.Second, 60 * time.Second, 120 * time.Second, 10 * time.Minute}
	for k, b := range budgets {
		at := time.Duration(float64(horizon) * (0.25 + 0.18*float64(k)))
		if k == len(budgets)-1 {
			at = horizon - 2*time.Minute
		}
		sc.Shutdowns = append(sc.Shutdowns, ScheduledShutdown{At: at, Budget: b})
	}
	return sc
}

func weightedPolicy(rng *rand.Rand, ps []RestartPolicy, w []float64) RestartPolicy {
	x := rng.Float64()
	var acc float64
	for i, wi := range w {
		acc += wi
		if x < acc {
			return ps[i]
		}
	}
	return ps[len(ps)-1]
}

func initBehavior(rng *rand.Rand) Behavior {
	return Behavior{
		StartDelayMin: 200 * time.Millisecond,
		StartDelayMax: 2 * time.Second,
		StartFailRate: 0.10,
		RunMin:        300 * time.Millisecond,
		RunMax:        3 * time.Second,
		ExitCode:      0,
		CrashRate:     0.08,
		LingerMin:     100 * time.Millisecond,
		LingerMax:     2 * time.Second,
	}
}

func sidecarBehavior(rng *rand.Rand) Behavior {
	// ~15% of sidecars are very slow to become ready, demonstrating the
	// blocked-main waiting reason on the web page.
	slowReady := rng.Float64() < 0.15
	readyMax := 4 * time.Second
	if slowReady {
		readyMax = 25 * time.Second
	}
	return Behavior{
		StartDelayMin: 300 * time.Millisecond,
		StartDelayMax: 3 * time.Second,
		StartFailRate: 0.06,
		ReadyDelayMin: 200 * time.Millisecond,
		ReadyDelayMax: readyMax,
		RunMin:        8 * time.Second,
		RunMax:        45 * time.Second, // finite: sidecars crash mid-run sometimes
		ExitCode:      0,
		CrashRate:     0.18,
		LingerMin:     500 * time.Millisecond,
		LingerMax:     6 * time.Second, // some sidecars ignore SIGTERM for a while
	}
}

func mainBehavior(rng *rand.Rand) Behavior {
	// ~20% of mains are long-running (no spontaneous exit); they only leave
	// when a node shutdown stops them — exercising Interrupted handling.
	forever := rng.Float64() < 0.20
	b := Behavior{
		StartDelayMin: 200 * time.Millisecond,
		StartDelayMax: 2500 * time.Millisecond,
		StartFailRate: 0.08,
		ExitCode:      0,
		CrashRate:     0.15,
		LingerMin:     300 * time.Millisecond,
		LingerMax:     7 * time.Second, // some mains cling after SIGTERM
	}
	if forever {
		b.RunMin = 0
		b.RunMax = 0
	} else {
		b.RunMin = 3 * time.Second
		b.RunMax = 40 * time.Second
		// Half the finite jobs exit non-zero sometimes even without "crash".
		if rng.Float64() < 0.3 {
			b.ExitCode = 1
		}
	}
	return b
}

// LoadScenario schedules scenario events onto the engine's virtual clock.
func LoadScenario(e *Engine, sc *Scenario) {
	for _, sp := range sc.Pods {
		sp := sp
		e.Clock.At(BaseTime.Add(sp.At), func() { e.AddPod(sp.Spec, sp.Seed) })
	}
	for _, sd := range sc.Shutdowns {
		sd := sd
		e.Clock.At(BaseTime.Add(sd.At), func() { e.Shutdown(sd.Budget) })
	}
}
