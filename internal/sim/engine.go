package sim

import (
	"math/rand/v2"
	"time"
)

// BaseTime is the fixed epoch of every simulation, so timestamps in the UI are
// human-readable while remaining independent of the host wall clock.
var BaseTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Engine bundles clock + node; the web layer and headless self-test drive the
// same engine, so the tested code is exactly the served code.
type Engine struct {
	Clock *Clock
	Node  *Node
	rng   *rand.Rand
}

func NewEngine(seed uint64) *Engine {
	clock := NewClock(BaseTime)
	rng := rand.New(rand.NewChaCha8(seedBytes(seed, 0xBEEF)))
	node := NewNode("node-1", clock, rng)
	return &Engine{Clock: clock, Node: node, rng: rng}
}

func (e *Engine) AddPod(spec PodSpec, seed uint64) *Pod {
	return e.Node.AddPod(spec, seed)
}

func (e *Engine) Shutdown(budget time.Duration) *ShutdownState {
	return e.Node.Shutdown(budget)
}

func seedBytes(seed uint64, salt uint64) [32]byte {
	var b [32]byte
	x := seed ^ (salt * 0x9E3779B97F4A7C15)
	for i := 0; i < 32; i++ {
		b[i] = byte(x >> ((i % 8) * 8))
	}
	return b
}
