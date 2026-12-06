package schedulertest_test

import (
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"pgregory.net/rapid"
)

// Invariant violations go through *rapid.T so rapid can shrink them.
func TestSchedulerProperties(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		start := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		// A small IdleTime lets fire-time gaps cross the idle window; the 7d default never does.
		idle := rapid.SampledFrom([]time.Duration{10 * time.Minute, time.Hour, 2 * time.Hour}).Draw(rt, "idleTime")
		sched := drawSchedule(rt, start, idle)

		d := schedulertest.NewDriver(t,
			schedulertest.WithStartTime(start),
			schedulertest.WithSchedule(sched),
			schedulertest.WithConfig(configWith(func(tw *scheduler.Tweakables) {
				tw.IdleTime = idle
			})),
			// Past an idle window of lag, V1 and V2 both close with the start still buffered.
			schedulertest.WithMaxSideEffectLag(idle/2),
			schedulertest.WithMaxRunDuration(idle/2),
		)
		hook := schedulertest.CheckInvariantsHook(rt)
		d.AfterStep = hook

		hook(d)

		numOps := rapid.IntRange(1, 60).Draw(rt, "numOps")
		for range numOps {
			applyRandomOp(rt, d)
		}

		res := d.Drain(drainHorizon(sched, idle))
		for _, v := range schedulertest.CheckDrained(res) {
			rt.Fatalf("scheduler liveness violation after drain (%s -> %s): %s",
				res.Start.Format("2006-01-02T15:04:05"), res.End.Format("2006-01-02T15:04:05"), v)
		}
	})
}

// Long enough for the spec to demand several actions, and for an exhausted schedule to idle-close.
func drainHorizon(sched *schedulepb.Schedule, idle time.Duration) time.Duration {
	interval := sched.GetSpec().GetInterval()[0].GetInterval().AsDuration()
	return max(3*interval+sched.GetSpec().GetJitter().AsDuration(), 2*idle) + time.Minute
}

func drawSchedule(rt *rapid.T, start time.Time, idle time.Duration) *schedulepb.Schedule {
	s := schedulertest.DefaultSchedule()

	intervalSec := rapid.SampledFrom([]int64{10, 30, 60, 300, 3600, 3 * 3600}).Draw(rt, "intervalSec")
	interval := time.Duration(intervalSec) * time.Second
	s.Spec.Interval[0].Interval = durationpb.New(interval)

	if jitterSec := rapid.SampledFrom([]int64{0, 1, 5, 30}).Draw(rt, "jitterSec"); jitterSec > 0 {
		s.Spec.Jitter = durationpb.New(time.Duration(jitterSec) * time.Second)
	}

	if catchupSec := rapid.SampledFrom([]int64{60, 300, 3600}).Draw(rt, "catchupSec"); catchupSec > 0 {
		s.Policies.CatchupWindow = durationpb.New(time.Duration(catchupSec) * time.Second)
	}

	s.Policies.OverlapPolicy = rapid.SampledFrom([]enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
		enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
		enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
	}).Draw(rt, "overlapPolicy")
	s.Policies.PauseOnFailure = rapid.Bool().Draw(rt, "pauseOnFailure")

	switch rapid.SampledFrom([]string{"forever", "endTime", "oneShot"}).Draw(rt, "shape") {
	case "endTime":
		n := rapid.IntRange(1, 4).Draw(rt, "firesBeforeEnd")
		s.Spec.EndTime = timestamppb.New(start.Add(time.Duration(n)*interval + time.Second))
	case "oneShot":
		offset := rapid.SampledFrom([]time.Duration{
			idle / 2, idle - time.Minute, idle, idle + time.Minute, 3 * idle,
		}).Draw(rt, "oneShotOffset")
		s.Spec.Interval[0].Interval = durationpb.New(time.Hour)
		s.Spec.Interval[0].Phase = durationpb.New(offset % time.Hour)
		s.Spec.StartTime = timestamppb.New(start.Add(offset))
		s.Spec.EndTime = timestamppb.New(start.Add(offset + time.Minute))
	default:
	}

	if rapid.Bool().Draw(rt, "paused") {
		s.State.Paused = true
	}
	if rapid.Bool().Draw(rt, "limited") {
		s.State.LimitedActions = true
		s.State.RemainingActions = int64(rapid.IntRange(0, 5).Draw(rt, "remainingActions"))
	}

	return s
}

// applyRandomOp draws one operation or fault and applies it to the driver.
func applyRandomOp(rt *rapid.T, d *schedulertest.Driver) {
	// Bias toward stepping; pure steps let InvokerExecuteTask lag behind generator and idle tasks.
	op := rapid.SampledFrom([]string{
		"step", "step", "pure", "pure", "sideEffect", "complete",
		"pause", "unpause", "trigger", "wait", "wait",
		"startFault", "startFault", "stopFault", "failWorkflow", "cancelWorkflow",
		"terminateWorkflow", "timeOutWorkflow", "redeliver", "unknownCompletion",
		"earlyCompletion", "redispatch", "dropCompletion",
	}).Draw(rt, "op")

	switch op {
	case "step":
		d.Step()
	case "pure":
		d.StepPure()
	case "sideEffect":
		d.StepSideEffect()
	case "complete":
		d.CompleteWorkflow()
	case "pause":
		_ = d.Pause()
	case "unpause":
		_ = d.Unpause()
	case "trigger":
		_ = d.TriggerImmediately()
	case "startFault":
		d.InjectStartFault(rapid.SampledFrom(schedulertest.StartFaults).Draw(rt, "startFault"))
	case "stopFault":
		d.InjectStopFault()
	case "failWorkflow":
		d.FailWorkflow()
	case "cancelWorkflow":
		d.CancelWorkflow()
	case "terminateWorkflow":
		d.TerminateWorkflow()
	case "timeOutWorkflow":
		d.TimeOutWorkflow()
	case "redeliver":
		d.RedeliverCompletion()
	case "unknownCompletion":
		d.DeliverUnknownCompletion()
	case "earlyCompletion":
		d.DeliverEarlyCompletion()
	case "dropCompletion":
		d.DropCompletion()
	case "redispatch":
		d.RedispatchSideEffect(rapid.IntRange(0, 1<<16).Draw(rt, "redispatchPick"))
	case "wait":
		// Lands the next external event between two task fire times.
		d.Wait(time.Duration(rapid.IntRange(1, 600).Draw(rt, "waitSec")) * time.Second)
	default:
		rt.Fatalf("unhandled op %q", op)
	}
}
