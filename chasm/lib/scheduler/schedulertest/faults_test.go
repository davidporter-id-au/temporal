package schedulertest_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
)

var faultStart = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

// One action per minute; violations from every settled state are collected.
func newFaultDriver(t *testing.T, edit func(*schedulepb.Schedule)) (*schedulertest.Driver, *[]schedulertest.Violation) {
	t.Helper()
	s := schedulertest.DefaultSchedule()
	if edit != nil {
		edit(s)
	}
	violations := new([]schedulertest.Violation)
	d := schedulertest.NewDriver(t,
		schedulertest.WithStartTime(faultStart),
		schedulertest.WithSchedule(s),
		schedulertest.WithConfig(configWith(func(tw *scheduler.Tweakables) { tw.IdleTime = time.Hour })),
		schedulertest.WithAfterStep(collectViolations(violations)),
	)
	return d, violations
}

func requireDrainsClean(t *testing.T, d *schedulertest.Driver, violations *[]schedulertest.Violation) schedulertest.DrainResult {
	t.Helper()
	res := d.Drain(10 * time.Minute)
	require.Empty(t, *violations)
	require.Empty(t, schedulertest.CheckDrained(res))
	return res
}

func TestFaults_RetryableStartErrorIsRetried(t *testing.T) {
	for _, fault := range []schedulertest.StartFault{
		schedulertest.StartUnavailable,
		schedulertest.StartRateLimited,
		schedulertest.StartBusyWorkflow,
		schedulertest.StartLostResponse,
	} {
		t.Run(fault.String(), func(t *testing.T) {
			d, violations := newFaultDriver(t, nil)
			d.InjectStartFault(fault)
			d.Step()

			snap := d.Snapshot()
			require.Len(t, snap.PendingStarts, 1, "the failed start stays buffered for a retry")
			require.Zero(t, snap.ActionCount)

			d.Step()
			snap = d.Snapshot()
			require.Empty(t, snap.PendingStarts)
			require.EqualValues(t, 1, snap.ActionCount)
			require.Contains(t, snap.StartedWorkflowIDs, "scheduled-wf-2020-01-01T00:01:00Z")
			require.Less(t, d.Now(), faultStart.Add(2*time.Minute), "the retry must not wait for the next action")

			requireDrainsClean(t, d, violations)
		})
	}
}

func TestFaults_NonRetryableStartErrorDropsTheStart(t *testing.T) {
	for _, fault := range []schedulertest.StartFault{
		schedulertest.StartAlreadyStarted,
		schedulertest.StartInvalid,
	} {
		t.Run(fault.String(), func(t *testing.T) {
			d, violations := newFaultDriver(t, nil)
			d.InjectStartFault(fault)
			d.Step()

			snap := d.Snapshot()
			require.Empty(t, snap.PendingStarts, "a start that cannot succeed is not retried")
			require.Zero(t, snap.ActionCount)
			require.Zero(t, snap.RunningWorkflows)

			// The schedule carries on with the next action.
			d.Step()
			require.Contains(t, d.Snapshot().StartedWorkflowIDs, "scheduled-wf-2020-01-01T00:02:00Z")
			requireDrainsClean(t, d, violations)
		})
	}
}

// A short workflow can finish, and its callback arrive, before the execute task records the start.
func TestFaults_CompletionBeatsStartResult(t *testing.T) {
	for _, policy := range []enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
		enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
		enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
		enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) { s.Policies.OverlapPolicy = policy })
			d.InjectStartFault(schedulertest.StartCompletesFirst)
			d.Step()

			snap := d.Snapshot()
			require.EqualValues(t, 1, snap.ActionCount)
			require.Zero(t, snap.RunningWorkflows, "the workflow already completed")
			require.Empty(t, snap.PendingStarts)

			// Nothing is left running to block the next action.
			d.Step()
			require.Contains(t, d.Snapshot().StartedWorkflowIDs, "scheduled-wf-2020-01-01T00:02:00Z")
			requireDrainsClean(t, d, violations)
		})
	}
}

func TestFaults_StrayCompletionsAreIgnored(t *testing.T) {
	d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) {
		s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
	})
	d.Step()
	require.True(t, d.DeliverUnknownCompletion())
	require.Equal(t, 1, d.Snapshot().RunningWorkflows, "an unknown completion must not complete the running workflow")

	require.True(t, d.CompleteWorkflow())
	require.True(t, d.RedeliverCompletion())
	require.True(t, d.RedeliverCompletion())

	snap := d.Snapshot()
	require.Zero(t, snap.RunningWorkflows)
	require.EqualValues(t, 1, snap.ActionCount)
	requireDrainsClean(t, d, violations)
}

func TestFaults_RedispatchedExecuteTaskStartsNothingTwice(t *testing.T) {
	d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) {
		s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	})
	d.Step()
	d.Step()
	before := d.Snapshot()
	require.EqualValues(t, 2, before.ActionCount)

	for pick := range 8 {
		require.True(t, d.RedispatchSideEffect(pick))
	}

	after := d.Snapshot()
	require.Equal(t, before.ActionCount, after.ActionCount)
	require.Equal(t, before.ServerStarted, after.ServerStarted)
	requireDrainsClean(t, d, violations)
}

func TestFaults_PauseOnFailure(t *testing.T) {
	cases := []struct {
		name       string
		end        func(*schedulertest.Driver) bool
		wantPaused bool
	}{
		{"failed", (*schedulertest.Driver).FailWorkflow, true},
		{"timed out", (*schedulertest.Driver).TimeOutWorkflow, true},
		// #11163: an operator stopping a run is not the workflow failing.
		{"canceled", (*schedulertest.Driver).CancelWorkflow, false},
		{"terminated", (*schedulertest.Driver).TerminateWorkflow, false},
		{"completed", (*schedulertest.Driver).CompleteWorkflow, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) { s.Policies.PauseOnFailure = true })
			d.Step()
			require.True(t, tc.end(d))
			require.Equal(t, tc.wantPaused, d.Snapshot().Paused)

			// Unpaused by the drain, the schedule resumes.
			res := requireDrainsClean(t, d, violations)
			require.Len(t, res.ExpectedWorkflowIDs, 10)
		})
	}
}

// A failed cancel or terminate is not retried, but the next action is not lost:
// it starts once the running workflow ends on its own.
func TestFaults_FailedStopStillStartsNextAction(t *testing.T) {
	for _, policy := range []enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
		enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) { s.Policies.OverlapPolicy = policy })
			d.Step()
			d.InjectStopFault()
			d.Step()

			snap := d.Snapshot()
			require.Equal(t, 1, snap.RunningWorkflows)
			require.Len(t, snap.PendingStarts, 1, "the next action waits for the running workflow")

			require.True(t, d.CompleteWorkflow())
			for d.StepSideEffect() {
			}
			require.Contains(t, d.Snapshot().StartedWorkflowIDs, "scheduled-wf-2020-01-01T00:02:00Z")
			requireDrainsClean(t, d, violations)
		})
	}
}

// The start's response is lost, the workflow completes before the retry, and
// the retry fails transiently. No further retry is armed for the start.
func lostResponseThenEarlyCompletion(t *testing.T) (*schedulertest.Driver, *[]schedulertest.Violation) {
	t.Helper()
	d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) {
		*s = *oneShotSchedule(faultStart, 5*time.Minute)
	})
	d.InjectStartFault(schedulertest.StartLostResponse)
	d.Step()
	require.True(t, d.DeliverEarlyCompletion())
	d.InjectStartFault(schedulertest.StartUnavailable)
	return d, violations
}

func TestFaults_StartRecordedAfterLostResponseAndEarlyCompletion(t *testing.T) {
	t.Skip("known bug: a start whose workflow completed before a failed retry is never retried again")

	d, violations := lostResponseThenEarlyCompletion(t)
	_, quiescent := d.RunToQuiescence(50)
	require.True(t, quiescent)

	snap := d.Snapshot()
	require.True(t, snap.Closed)
	require.Empty(t, *violations)
	require.EqualValues(t, 1, snap.ActionCount, "the workflow ran, so the action must be counted")
}

// Pins that the ledger catches the bug above. Once the bug is fixed this fails:
// delete it along with tolerateKnownBugUnrecordedCompletion.
func TestFaults_DetectsStartNeverRecorded(t *testing.T) {
	d, violations := lostResponseThenEarlyCompletion(t)
	_, quiescent := d.RunToQuiescence(50)
	require.True(t, quiescent)
	require.Empty(t, *violations, "the default invariants excuse the known bug")
	require.True(t, d.Snapshot().Closed)
	require.Zero(t, d.Snapshot().ActionCount, "the action that ran is not counted")

	d, violations = lostResponseThenEarlyCompletion(t)
	schedulertest.StrictDrain(t)
	_, quiescent = d.RunToQuiescence(50)
	require.True(t, quiescent)
	require.Equal(t, []string{"ledger-lost-start"}, uniq(violationNames(*violations)))
}

// stepUntil runs the schedule until its clock reaches t.
func stepUntil(d *schedulertest.Driver, t time.Time) {
	for d.Now().Before(t) && d.Step() {
	}
}

// A workflow closes and its completion callback never arrives. The schedule
// must notice by describing the workflow, rather than wait on it forever.
func TestFaults_DroppedCompletionIsRecovered(t *testing.T) {
	for _, policy := range []enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) {
				s.Policies.OverlapPolicy = policy
			})
			d.Step()
			require.Equal(t, 1, d.Snapshot().RunningWorkflows)
			require.True(t, d.DropCompletion())

			// The workflow started at 00:01, so its first check is at 00:11.
			stepUntil(d, faultStart.Add(10*time.Minute))
			snap := d.Snapshot()
			require.Equal(t, 1, snap.LostCompletions, "nothing has told the schedule yet")
			require.Len(t, snap.StartedWorkflowIDs, 1, "later actions wait behind the workflow")
			require.Zero(t, d.DescribeCalls())

			stepUntil(d, faultStart.Add(12*time.Minute))
			snap = d.Snapshot()
			require.Zero(t, snap.LostCompletions, "the check recorded the completion")
			require.Equal(t, 1, d.DescribeCalls())
			require.Greater(t, len(snap.StartedWorkflowIDs), 1, "the schedule is running actions again")

			requireDrainsClean(t, d, violations)
		})
	}
}

// A workflow that closed moments ago may still deliver its callback, which
// carries the result a describe cannot. The check leaves it for the next one.
func TestFaults_CompletionCheckWaitsOutTheCallbackGracePeriod(t *testing.T) {
	d, violations := newFaultDriver(t, nil)
	d.Step()
	stepUntil(d, faultStart.Add(10*time.Minute))
	require.True(t, d.DropCompletion())

	stepUntil(d, faultStart.Add(12*time.Minute))
	require.Equal(t, 1, d.DescribeCalls(), "checked at 00:11, a minute after the workflow closed")
	require.Equal(t, 1, d.Snapshot().LostCompletions, "too soon to rule out a callback in flight")

	stepUntil(d, faultStart.Add(22*time.Minute))
	require.Equal(t, 2, d.DescribeCalls(), "checked again at 00:21")
	require.Zero(t, d.Snapshot().LostCompletions)

	requireDrainsClean(t, d, violations)
}

// A healthy long-running workflow costs a describe at doubling intervals, not
// one per action it blocks.
func TestFaults_RunningWorkflowIsCheckedWithBackoff(t *testing.T) {
	d, violations := newFaultDriver(t, nil)
	d.Step()

	// Started at 00:01; checks fall 10, 20, 40, 80, 160, 320, 640 and 1120
	// minutes later. The next would be at 1600.
	stepUntil(d, faultStart.Add(time.Minute+24*time.Hour))
	require.Equal(t, 8, d.DescribeCalls())
	snap := d.Snapshot()
	require.Equal(t, 1, snap.RunningWorkflows)
	require.Len(t, snap.StartedWorkflowIDs, 1)
	require.Empty(t, *violations)
}

// Turning the checks off stops the describes but not the timers, so turning
// them back on covers workflows that were already running.
func TestFaults_CompletionCheckKillSwitch(t *testing.T) {
	enabled := false
	cfg := schedulertest.DefaultConfig()
	cfg.Tweakables = func(string) scheduler.Tweakables {
		tweakables := scheduler.DefaultTweakables
		tweakables.EnableCompletionCheck = enabled
		return tweakables
	}
	violations := new([]schedulertest.Violation)
	d := schedulertest.NewDriver(t,
		schedulertest.WithStartTime(faultStart),
		schedulertest.WithSchedule(schedulertest.DefaultSchedule()),
		schedulertest.WithConfig(cfg),
		schedulertest.WithAfterStep(collectViolations(violations)),
	)
	d.Step()
	require.True(t, d.DropCompletion())

	stepUntil(d, faultStart.Add(45*time.Minute))
	require.Zero(t, d.DescribeCalls())
	require.Equal(t, 1, d.Snapshot().LostCompletions)

	// The next check after 00:45 is 80 minutes after the 00:01 start.
	enabled = true
	stepUntil(d, faultStart.Add(82*time.Minute))
	require.Equal(t, 1, d.DescribeCalls())
	require.Zero(t, d.Snapshot().LostCompletions)
	require.Empty(t, *violations)
}
