package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"podsim/internal/sim"
	"podsim/internal/web"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "selftest":
		runSelfTest(os.Args[2:])
	case "serve":
		runServe(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `podsim — node agent simulating pod lifecycle ordering

Usage:
  podsim selftest [--pods N] [--seed S] [--seeds K]
      Run the fixed-seed workload and verify every ordering/verdict invariant.
  podsim serve [--pods N] [--seed S] [--addr :8080]
      Run the workload with a virtual, fast-forwardable clock and serve the UI.
`)
}

func runSelfTest(args []string) {
	fs := flag.NewFlagSet("selftest", flag.ExitOnError)
	pods := fs.Int("pods", 300, "number of container groups to generate")
	seed := fs.Uint64("seed", 20261201, "base RNG seed")
	seeds := fs.Int("seeds", 1, "number of distinct seeds to run")
	_ = fs.Parse(args)

	total := &sim.Report{ByPhase: map[string]int{}}
	var worstOverrun time.Duration
	start := time.Now()
	for k := 0; k < *seeds; k++ {
		sd := *seed + uint64(k)*7919
		engine := sim.NewEngine(sd)
		scenario := sim.GenerateScenario(sd, *pods)
		sim.LoadScenario(engine, scenario)
		rep := sim.RunChecks(engine, scenario, 5_000_000)
		fmt.Printf("seed %d: pods=%d phases=%v restarts=%d forceKills=%d verdictMatch=%d/%d sidecarStuck=%d failures=%d maxOverrun=%s\n",
			sd, rep.Pods, rep.ByPhase, rep.TotalRestarts, rep.ForceKills,
			rep.PhaseMatches, rep.PhaseMatches+rep.PhaseMismatches,
			rep.SidecarStuck, len(rep.Failures), rep.MaxStopOverrun)
		for ph, n := range rep.ByPhase {
			total.ByPhase[ph] += n
		}
		total.Pods += rep.Pods
		total.Failures = append(total.Failures, rep.Failures...)
		total.PhaseMatches += rep.PhaseMatches
		total.PhaseMismatches += rep.PhaseMismatches
		total.SidecarStuck += rep.SidecarStuck
		total.TotalRestarts += rep.TotalRestarts
		total.ForceKills += rep.ForceKills
		if rep.MaxStopOverrun > worstOverrun {
			worstOverrun = rep.MaxStopOverrun
		}
		if !rep.OK() {
			for _, f := range rep.Failures {
				fmt.Printf("  FAIL [%s] pod=%s %s\n", f.Rule, f.Pod, f.Detail)
			}
		}
	}
	fmt.Printf("\n==== SUMMARY (%d seed(s), %d pods, wall time %s) ====\n", *seeds, total.Pods, time.Since(start).Round(time.Millisecond))
	fmt.Printf("phases: %v\n", total.ByPhase)
	fmt.Printf("verdict oracle matches: %d, mismatches: %d\n", total.PhaseMatches, total.PhaseMismatches)
	fmt.Printf("sidecar-caused stuck tasks: %d (required 0)\n", total.SidecarStuck)
	fmt.Printf("restart events: %d, force kills: %d, worst stop overrun: %s\n",
		total.TotalRestarts, total.ForceKills, worstOverrun)
	if total.OK() {
		fmt.Println("ALL CHECKS PASSED ✅")
		return
	}
	fmt.Printf("CHECK FAILURES: %d ❌\n", len(total.Failures))
	os.Exit(1)
}

func runServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	pods := fs.Int("pods", 300, "number of container groups to generate")
	seed := fs.Uint64("seed", 20261201, "base RNG seed")
	addr := fs.String("addr", ":8080", "listen address")
	_ = fs.Parse(args)

	engine := sim.NewEngine(*seed)
	scenario := sim.GenerateScenario(*seed, *pods)
	sim.LoadScenario(engine, scenario)
	srv := web.NewServer(engine)
	srv.Start()
	fmt.Printf("podsim UI on http://localhost%s (pods=%d seed=%d)\n", *addr, *pods, *seed)
	if err := http.ListenAndServe(*addr, srv.Routes()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
