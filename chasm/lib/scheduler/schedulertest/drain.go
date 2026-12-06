package schedulertest

import (
	"fmt"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	schedulerinternal "go.temporal.io/server/chasm/lib/scheduler/internal"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/util"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
)

// drainMaxSteps bounds a drain so a schedule that re-arms a task at the same
// instant forever fails the test instead of hanging it.
const drainMaxSteps = 20000

// tolerateKnownBugPatchSkipsJitteredAction excuses a known bug so the property
// test can keep looking for others. Scheduler.Patch stamps Info.UpdateTime on
// every patch (pause, unpause, trigger, backfill), and the generator then moves
// its high-water mark up to UpdateTime. A patch that lands after an action's
// nominal time but before its jittered fire time therefore drops that action:
// the next spec search starts past its nominal time. V1 only stamps UpdateTime
// on a schedule update, never on a patch, and does not drop it.
//
// TestDrain_PatchBetweenNominalAndJitteredTime is the regression test; delete
// this once it passes.
var tolerateKnownBugPatchSkipsJitteredAction = true

// drainRecoverySteps bounds how long a drain waits for starts already in retry
// backoff to be sent before it opens its window.
const drainRecoverySteps = 200

// drainCompletionCheckWindow is how long a drain waits for completion checks to
// notice workflows whose callback was dropped: longer than two of the widest
// gaps between checks, so one check falling inside the callback grace period
// still leaves another.
const drainCompletionCheckWindow = 17 * time.Hour

// DrainResult is what a Drain observed. It is the input to CheckDrained.
type DrainResult struct {
	// Start is the clock when the drain window opened: after the schedule was
	// unpaused, everything already runnable had settled, and starts in retry
	// backoff had been sent. End is Start plus
	// the horizon.
	Start, End time.Time
	// Before and After are the settled states at the two ends of the window.
	Before, After Snapshot
	// ExpectedWorkflowIDs are the workflow IDs of the actions the spec demands
	// inside (Start, End], in order.
	ExpectedWorkflowIDs []string
	// SpecExhausted is true if the spec had no action after Start.
	SpecExhausted bool
	// IdleTime is the configured idle period, and Horizon the window length.
	IdleTime time.Duration
	Horizon  time.Duration
	// Truncated is true if the drain hit drainMaxSteps before reaching End.
	Truncated bool
}

// Drain is the liveness epilogue for a test that drove the schedule through an
// arbitrary history. It removes every legitimate reason for the schedule not to
// make progress (it clears injected faults, unpauses, completes every running
// workflow as soon as it starts, and dispatches every task on time) and then runs the schedule for
// horizon. A schedule that still holds an unsent start, still counts a workflow
// as running, or misses an action its spec demands in that window is stuck.
//
// Pass a horizon of several intervals (plus jitter) so the spec demands actions
// inside it, and longer than IdleTime so an exhausted schedule must close.
//
// AfterStep keeps running throughout, so per-step invariants still apply.
func (d *Driver) Drain(horizon time.Duration) DrainResult {
	d.T.Helper()

	d.ClearFaults()

	// Only a paused schedule is patched: a patch is itself an event the schedule
	// has to survive, and the drain must not add one of its own.
	wasPaused := d.Snapshot().Paused
	if wasPaused {
		// Rejected for a closed or migrating schedule; both are judged by CheckDrained.
		_ = d.Unpause()
	}
	d.settle()

	// A start left in retry backoff still blocks overlapping actions, so let the
	// backlog clear before holding the schedule to its spec. A backlog that
	// never clears surfaces as drain-stranded-start.
	for range drainRecoverySteps {
		if len(d.Snapshot().unsentStarts()) == 0 || !d.Step() {
			break
		}
		d.settle()
	}

	// A workflow whose completion callback was dropped also blocks overlapping
	// actions, until a completion check notices it closed. Give the checks the
	// longest they can take; one that never notices surfaces as
	// drain-phantom-running.
	recoverBy := d.Now().Add(drainCompletionCheckWindow)
	for range drainMaxSteps {
		next, ok := d.nextFireTime()
		if d.Snapshot().LostCompletions == 0 || !ok || next.After(recoverBy) {
			break
		}
		d.Step()
		d.settle()
	}

	res := DrainResult{
		Start:    d.Now(),
		Before:   d.Snapshot(),
		IdleTime: d.Config.Tweakables(Namespace).IdleTime,
		Horizon:  horizon,
	}
	res.End = res.Start.Add(horizon)
	res.ExpectedWorkflowIDs, res.SpecExhausted = d.expectedActions(res.Start, res.End, wasPaused)

	steps := 0
	for {
		d.settle()
		next, ok := d.nextFireTime()
		if !ok || next.After(res.End) {
			break
		}
		if steps++; steps > drainMaxSteps {
			res.Truncated = true
			break
		}
		d.Step()
	}
	d.settle()

	res.After = d.Snapshot()
	return res
}

// settle completes every running workflow and dispatches every due side-effect
// task, without moving the clock, until neither makes progress.
func (d *Driver) settle() {
	d.T.Helper()
	for range drainMaxSteps {
		progressed := false
		for d.CompleteWorkflow() {
			progressed = true
		}
		for d.StepSideEffect() {
			progressed = true
		}
		if !progressed {
			return
		}
	}
	d.T.Fatalf("settle did not reach a fixpoint in %d rounds", drainMaxSteps)
}

// expectedActions returns the workflow IDs of the actions the schedule's
// current spec fires in (start, end], and whether the spec has no action at
// all after start. It walks the spec exactly as the generator does.
//
// An action fires at its jittered time, so one whose nominal time is at or
// before start can still be due inside the window. Those count too, unless the
// schedule was paused when the window opened: time spent paused is skipped by
// nominal time, as in V1.
func (d *Driver) expectedActions(start, end time.Time, wasPaused bool) (ids []string, exhausted bool) {
	d.T.Helper()

	var spec *schedulepb.ScheduleSpec
	var workflowID string
	var updateTime, createTime time.Time
	d.ReadScheduler(func(s *scheduler.Scheduler, _ chasm.Context) {
		spec = common.CloneProto(s.Schedule.GetSpec())
		workflowID = s.WorkflowID()
		updateTime = s.Info.GetUpdateTime().AsTime()
		createTime = s.Info.GetCreateTime().AsTime()
	})

	builder := legacyscheduler.NewSpecBuilder(
		dynamicconfig.SchedulerSpecWarnIterations.Get(dynamicconfig.NewNoopCollection()),
		dynamicconfig.SchedulerSpecMaxIterations.Get(dynamicconfig.NewNoopCollection()),
	)
	compiled, err := builder.NewCompiledSpec(spec)
	if err != nil {
		d.T.Fatalf("expectedActions: schedule spec does not compile: %v", err)
	}

	// Scheduler.jitterSeed.
	seed := NamespaceID + "-" + ScheduleID
	exhausted = true
	after := start
	if !wasPaused {
		// Only nominal times after creation are ever taken.
		after = util.MaxTime(start.Add(-spec.GetJitter().AsDuration()-time.Second), createTime)
	}
	for {
		next, err := compiled.GetNextTime(seed, after)
		if err != nil {
			d.T.Fatalf("expectedActions: GetNextTime failed: %v", err)
		}
		if next.Next.IsZero() {
			break
		}
		if next.Next.After(end) {
			exhausted = false
			break
		}
		after = next.Next
		if !next.Next.After(start) {
			continue
		}
		exhausted = false
		// The generator discards actions that predate the last update.
		if updateTime.After(next.Next) {
			continue
		}
		if tolerateKnownBugPatchSkipsJitteredAction && !updateTime.Before(next.Nominal) {
			continue
		}
		ids = append(ids, schedulerinternal.GenerateWorkflowID(workflowID, next.Nominal))
	}
	return ids, exhausted
}

// CheckDrained evaluates the liveness invariants against a completed Drain. An
// empty result means the schedule recovered and did its job once nothing stood
// in its way.
//
// Unlike CheckInvariants, which asks "has anything gone wrong yet" of a single
// state, these ask "did the good thing eventually happen", which is only
// answerable once the test has stopped interfering.
func CheckDrained(res DrainResult) []Violation {
	var violations []Violation
	add := func(name, format string, args ...any) {
		violations = append(violations, Violation{Name: name, Message: fmt.Sprintf(format, args...)})
	}

	after := res.After
	if after.IsSentinel || after.Migrating {
		// A sentinel takes no actions; a migrating schedule hands its work to V1.
		return nil
	}

	if res.Truncated {
		add("drain-livelock",
			"drain did not reach %s within %d steps (clock stopped at %s): the schedule keeps re-arming a task that makes no progress",
			fmtTime(res.End), drainMaxSteps, fmtTime(after.Now))
	}

	// (1) Nothing left unsent: with no workflow running and every task
	// dispatched, a start still in the buffer has nothing left to wait for.
	// A schedule that idled out still waiting on a dropped callback is excused,
	// as in ledger-lost-start.
	closedWaiting := after.Closed && after.LostCompletions > 0
	if stranded := after.unsentStarts(); len(stranded) > 0 && !closedWaiting {
		add("drain-stranded-start",
			"%d buffered start(s) were never sent although nothing is running and no task is overdue "+
				"(deferred=%d closed=%v): %v",
			len(stranded), after.DeferredStarts, after.Closed, stranded)
	}

	// (2) Every completion was recorded: the delivered ones from their
	// callbacks, the dropped ones by a completion check. A schedule that closed
	// first is excused the dropped ones: it idles out IdleTime after its last
	// action whether or not that action is still running, and the tests' short
	// IdleTime can end before the first check is due.
	running := after.RunningWorkflows
	if after.Closed {
		running -= after.LostCompletions
	}
	if running > 0 {
		add("drain-phantom-running",
			"%d workflow(s) still counted as running after every completion was delivered or had time to be checked for (%d with a dropped callback)",
			running, after.LostCompletions)
	}

	// (2a) The customer-visible action count matches the workflows that started.
	// It never exceeds them. It may trail them only by starts whose response was
	// lost: the scheduler was told those failed, and may have given up on them.
	counted := after.ActionCount
	if tolerateKnownBugUnrecordedCompletion {
		counted += int64(len(after.UnrecordedCompletions))
	}
	if after.ActionCount > after.ServerStarted || counted < after.ServerStarted-after.LostResponses {
		add("drain-action-count",
			"Info.ActionCount is %d but %d workflow(s) were started (%d with a lost response, %d completed before their start was recorded)",
			after.ActionCount, after.ServerStarted, after.LostResponses, len(after.UnrecordedCompletions))
	}

	// (3) The schedule did its job: every action the spec demands inside the
	// window was started. Workflows complete instantly during a drain, so no
	// overlap policy has grounds to skip one. A limited schedule may run out
	// of actions instead, so it is only held to its budget.
	var missed []string
	for _, id := range res.ExpectedWorkflowIDs {
		if _, ok := after.StartedWorkflowIDs[id]; !ok {
			missed = append(missed, id)
		}
	}
	limited := res.Before.LimitedActions || after.LimitedActions
	switch {
	case len(missed) == 0:
	case limited && after.RemainingActions == 0:
	default:
		add("drain-missed-action",
			"%d of %d action(s) due in (%s, %s] never started (closed=%v paused=%v idleCloseTime=%s): %v",
			len(missed), len(res.ExpectedWorkflowIDs), fmtTime(res.Start), fmtTime(res.End),
			after.Closed, after.Paused, fmtTime(after.IdleCloseTime), missed)
	}

	// (4) A schedule with nothing left to do closes once IdleTime has passed.
	done := res.SpecExhausted || (res.Before.LimitedActions && res.Before.RemainingActions == 0)
	if done && res.IdleTime > 0 && res.Horizon > res.IdleTime && !after.Closed && !after.IsHeldOpen {
		add("drain-never-closed",
			"schedule has no action left and nothing running, but is still open %s after the drain began "+
				"(IdleTime=%s idleCloseTime=%s hasPendingTask=%v)",
			res.Horizon, res.IdleTime, fmtTime(after.IdleCloseTime), after.HasPendingTask)
	}

	// (5) An idle deadline that has passed must have closed the schedule.
	if !after.Closed && !after.IdleCloseTime.IsZero() && after.IdleCloseTime.Before(after.Now) {
		add("drain-idle-overdue",
			"idle close was due at %s but the schedule is still open at %s",
			fmtTime(after.IdleCloseTime), fmtTime(after.Now))
	}

	return violations
}

func fmtTime(t time.Time) string {
	if t.IsZero() {
		return "none"
	}
	return t.UTC().Format("2006-01-02T15:04:05")
}
