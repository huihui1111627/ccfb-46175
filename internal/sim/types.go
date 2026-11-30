package sim

import (
	"time"
)

// ContainerKind distinguishes the three roles inside a pod. Init containers run
// sequentially first; sidecars are long-lived services that must be ready
// before main containers; main containers do the actual work.
type ContainerKind int

const (
	KindInit ContainerKind = iota
	KindSidecar
	KindMain
)

func (k ContainerKind) String() string {
	switch k {
	case KindInit:
		return "init"
	case KindSidecar:
		return "sidecar"
	default:
		return "main"
	}
}

// RestartPolicy controls main-container restarts, mirroring the familiar
// Never / OnFailure / Always semantics.
type RestartPolicy int

const (
	RestartNever RestartPolicy = iota
	RestartOnFailure
	RestartAlways
)

func ParseRestartPolicy(s string) RestartPolicy {
	switch s {
	case "Never":
		return RestartNever
	case "Always":
		return RestartAlways
	default:
		return RestartOnFailure
	}
}

func (p RestartPolicy) String() string {
	switch p {
	case RestartNever:
		return "Never"
	case RestartAlways:
		return "Always"
	default:
		return "OnFailure"
	}
}

// Behavior is the scripted behavior of one container. Values are ranges in
// virtual time; the engine draws an actual value per attempt via the RNG.
type Behavior struct {
	// StartDelay: time from the start signal until the process is "running".
	StartDelayMin, StartDelayMax time.Duration
	// StartFailRate: probability this attempt fails to start (exit code 128).
	StartFailRate float64
	// ReadyDelay: extra time after running before a sidecar reports ready.
	// Ignored for init/main containers.
	ReadyDelayMin, ReadyDelayMax time.Duration
	// RunMin/RunMax: time from running until a spontaneous exit. A zero max
	// means the container runs until stopped (never exits on its own).
	RunMin, RunMax time.Duration
	// ExitCode used when the spontaneous exit happens (0 = success).
	ExitCode int
	// CrashRate: probability the spontaneous exit is a crash regardless of
	// ExitCode (non-zero exit), used to model mid-run crashes.
	CrashRate float64
	// LingerMin/LingerMax: time the process ignores SIGTERM before dying.
	LingerMin, LingerMax time.Duration
}

// Spec for one container.
type ContainerSpec struct {
	Name     string
	Kind     ContainerKind
	Behavior Behavior
}

// PodSpec is the static declaration of a pod.
type PodSpec struct {
	Name          string
	UID           string
	Priority      int // higher = more important; shut down last
	Init          []ContainerSpec
	Sidecars      []ContainerSpec
	Mains         []ContainerSpec
	RestartPolicy RestartPolicy
	// BackoffLimit: failed init / main attempts allowed before the whole pod
	// gives up with CrashLoopBackOff.
	BackoffLimit int
	// StopGrace is the overall time cap for the pod's reverse-order shutdown.
	StopGrace time.Duration
	// OneShot marks a Job-style pod: when all mains finish, sidecars are torn
	// down automatically and the pod verdict comes from mains only.
	OneShot bool
}

// ContainerState is the lifecycle state of a single container.
type ContainerState int

const (
	CtWaiting ContainerState = iota
	CtStarting
	CtRunning
	CtReady
	CtTerminated
)

func (s ContainerState) String() string {
	switch s {
	case CtStarting:
		return "Starting"
	case CtRunning:
		return "Running"
	case CtReady:
		return "Ready"
	case CtTerminated:
		return "Terminated"
	default:
		return "Waiting"
	}
}

// Attempt is one full start-to-exit record of a container.
type Attempt struct {
	AttemptNo int
	StartedAt time.Time
	ReadyAt   time.Time // zero for init/main
	EndedAt   time.Time
	ExitCode  int
	Reason    string // e.g. Completed, Error, StartError, CrashLoopBackOff-kill, SIGKILL
}

// EventType labels timeline events shown on the web page.
type EventType string

const (
	EvPodCreated      EventType = "pod-created"
	EvInitStart       EventType = "init-start"
	EvInitDone        EventType = "init-done"
	EvInitFailed      EventType = "init-failed"
	EvSidecarStart    EventType = "sidecar-start"
	EvSidecarReady    EventType = "sidecar-ready"
	EvSidecarCrashed  EventType = "sidecar-crashed"
	EvMainStart       EventType = "main-start"
	EvMainExited      EventType = "main-exited"
	EvRestart         EventType = "restart"
	EvBackoff         EventType = "backoff"
	EvPodStopBegin    EventType = "pod-stop-begin"
	EvSigterm         EventType = "sigterm"
	EvSigkill         EventType = "sigkill"
	EvSidecarStop     EventType = "sidecar-stop"
	EvPodSucceeded    EventType = "pod-succeeded"
	EvPodFailed       EventType = "pod-failed"
	EvPodInterrupted  EventType = "pod-interrupted"
	EvNodeShutdown    EventType = "node-shutdown"
	EvNodeShutdownEnd EventType = "node-shutdown-end"
)

// Event is one point on a pod's (or the node's) timeline.
type Event struct {
	Time      time.Time
	Type      EventType
	Pod       string // empty for node-level events
	Container string
	Message   string
}

// PodPhase is the coarse, user-facing phase of the whole pod.
type PodPhase int

const (
	PodPending PodPhase = iota
	PodRunning
	PodSucceeded
	PodFailed
	PodInterrupted
)

func (p PodPhase) String() string {
	switch p {
	case PodRunning:
		return "Running"
	case PodSucceeded:
		return "Succeeded"
	case PodFailed:
		return "Failed"
	case PodInterrupted:
		return "Interrupted"
	default:
		return "Pending"
	}
}
