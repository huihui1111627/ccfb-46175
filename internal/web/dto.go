package web

import (
	"time"

	"podsim/internal/sim"
)

// All DTOs are plain value snapshots so the UI never touches live state.

type AttemptDTO struct {
	No        int    `json:"no"`
	StartedAt string `json:"startedAt"`
	ReadyAt   string `json:"readyAt,omitempty"`
	EndedAt   string `json:"endedAt"`
	ExitCode  int    `json:"exitCode"`
	Reason    string `json:"reason"`
}

type ContainerDTO struct {
	Name       string       `json:"name"`
	Kind       string       `json:"kind"`
	State      string       `json:"state"`
	Attempts   []AttemptDTO `json:"attempts"`
	AttemptNo  int          `json:"attemptNo"`
	Restarts   int          `json:"restarts"`
	ExitCode   int          `json:"exitCode,omitempty"`
	StartedAt  string       `json:"startedAt,omitempty"`
	ReadyAt    string       `json:"readyAt,omitempty"`
	EndedAt    string       `json:"endedAt,omitempty"`
	WaitReason string       `json:"waitReason,omitempty"`
}

type EventDTO struct {
	Time      string `json:"time"`
	Type      string `json:"type"`
	Container string `json:"container,omitempty"`
	Message   string `json:"message"`
}

type ContributionDTO struct {
	Source string `json:"source"`
	State  string `json:"state"`
	Counts string `json:"counts"`
}

type PodDTO struct {
	Name           string            `json:"name"`
	Phase          string            `json:"phase"`
	Stage          string            `json:"stage"`
	Priority       int               `json:"priority"`
	RestartPolicy  string            `json:"restartPolicy"`
	BackoffLimit   int               `json:"backoffLimit"`
	BackoffUsed    int               `json:"backoffUsed"`
	StopGrace      string            `json:"stopGrace"`
	StopDuration   string            `json:"stopDuration,omitempty"`
	OneShot        bool              `json:"oneShot"`
	CreatedAt      string            `json:"createdAt"`
	WaitingReason  string            `json:"waitingReason"`
	FailureMessage string            `json:"failureMessage,omitempty"`
	ShutdownSlot   string            `json:"shutdownSlot,omitempty"`
	Containers     []ContainerDTO    `json:"containers"`
	Contributions  []ContributionDTO `json:"contributions"`
	Events         []EventDTO        `json:"events"`
}

type SlotDTO struct {
	PodName     string `json:"podName"`
	Priority    int    `json:"priority"`
	Position    int    `json:"position"`
	Of          int    `json:"of"`
	PlannedAt   string `json:"plannedAt"`
	ActualStart string `json:"actualStart,omitempty"`
	Deadline    string `json:"deadline"`
	Budget      string `json:"budget"`
	ForceKilled bool   `json:"forceKilled"`
}

type ShutdownDTO struct {
	Index      int       `json:"index"`
	StartedAt  string    `json:"startedAt"`
	Deadline   string    `json:"deadline"`
	EndedAt    string    `json:"endedAt,omitempty"`
	Budget     string    `json:"budget"`
	Active     bool      `json:"active"`
	Slots      []SlotDTO `json:"slots"`
	ForceKills int       `json:"forceKills"`
}

type NodeDTO struct {
	Name        string         `json:"name"`
	Now         string         `json:"now"`
	Running     bool           `json:"running"`
	Speed       float64        `json:"speed"`
	Pending     int            `json:"pendingTimers"`
	PhaseCounts map[string]int `json:"phaseCounts"`
	Shutdowns   []ShutdownDTO  `json:"shutdowns"`
}

type SnapshotDTO struct {
	Node NodeDTO  `json:"node"`
	Pods []PodDTO `json:"pods"`
}

func fmtTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format("15:04:05.000")
}

func buildSnapshot(e *sim.Engine, s *Server) SnapshotDTO {
	counts := map[string]int{}
	pods := make([]PodDTO, 0, len(e.Node.Pods()))
	for _, p := range e.Node.Pods() {
		counts[p.Phase.String()]++
		pods = append(pods, buildPod(p))
	}
	sds := make([]ShutdownDTO, 0, len(e.Node.Shutdowns()))
	fk := 0
	for _, sd := range e.Node.Shutdowns() {
		slots := make([]SlotDTO, 0, len(sd.Slots))
		for _, sl := range sd.Slots {
			if sl.ForceKilled {
				fk++
			}
			slots = append(slots, SlotDTO{
				PodName: sl.PodName, Priority: sl.Priority,
				Position: sl.Position, Of: sl.Of,
				PlannedAt: fmtTime(sl.PlannedAt), ActualStart: fmtTime(sl.ActualStart),
				Deadline: fmtTime(sl.Deadline), Budget: sl.Budget.String(),
				ForceKilled: sl.ForceKilled,
			})
		}
		sds = append(sds, ShutdownDTO{
			Index: sd.Index, StartedAt: fmtTime(sd.StartedAt), Deadline: fmtTime(sd.Deadline),
			EndedAt: fmtTime(sd.EndedAt), Budget: sd.Budget.String(), Active: sd.IsActive(),
			Slots: slots,
		})
	}
	return SnapshotDTO{
		Node: NodeDTO{
			Name: e.Node.Name, Now: fmtTime(e.Clock.Now()), Running: s.running, Speed: s.speed,
			Pending: e.Clock.Pending(), PhaseCounts: counts, Shutdowns: sds,
		},
		Pods: pods,
	}
}

func buildPod(p *sim.Pod) PodDTO {
	dto := PodDTO{
		Name: p.Spec.Name, Phase: p.Phase.String(), Stage: p.Stage.String(),
		Priority: p.Spec.Priority, RestartPolicy: p.Spec.RestartPolicy.String(),
		BackoffLimit: p.Spec.BackoffLimit, BackoffUsed: p.BackoffUsed(),
		StopGrace: p.Spec.StopGrace.String(), OneShot: p.Spec.OneShot,
		CreatedAt: fmtTime(p.CreatedAt()), WaitingReason: p.WaitingReason(),
		FailureMessage: p.FailureMessage(), ShutdownSlot: p.ShutdownSlot,
	}
	if p.Done() {
		dto.StopDuration = p.StopDuration().String()
	}
	for _, c := range p.AllContainers() {
		cd := ContainerDTO{
			Name: c.Name(), Kind: c.Kind().String(), State: c.State.String(),
			AttemptNo: c.AttemptNo, Restarts: c.Restarts, ExitCode: c.ExitCode,
			StartedAt: fmtTime(c.StartedAt), ReadyAt: fmtTime(c.ReadyAt), EndedAt: fmtTime(c.EndedAt),
		}
		for _, a := range c.Attempts {
			cd.Attempts = append(cd.Attempts, AttemptDTO{
				No: a.AttemptNo, StartedAt: fmtTime(a.StartedAt), ReadyAt: fmtTime(a.ReadyAt),
				EndedAt: fmtTime(a.EndedAt), ExitCode: a.ExitCode, Reason: a.Reason,
			})
		}
		dto.Containers = append(dto.Containers, cd)
	}
	for _, c := range p.StatusContributions() {
		dto.Contributions = append(dto.Contributions, ContributionDTO{Source: c.Source, State: c.State, Counts: c.Counts})
	}
	for _, ev := range p.Events {
		dto.Events = append(dto.Events, EventDTO{
			Time: fmtTime(ev.Time), Type: string(ev.Type), Container: ev.Container, Message: ev.Message,
		})
	}
	return dto
}
