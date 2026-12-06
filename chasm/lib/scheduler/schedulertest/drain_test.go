package schedulertest_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"google.golang.org/protobuf/types/known/durationpb"
)

var drainStart = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

func TestDrain_HealthySchedule(t *testing.T) {
	const idle = time.Hour

	cases := []struct {
		name string
		edit func(*schedulepb.Schedule)
		// Run before the drain, leaving the schedule mid-flight.
		disturb func(*schedulertest.Driver)
		// Actions the drain window must start; -1 skips the count check.
		wantStarted int
		wantClosed  bool
	}{
		{
			name:        "skip, workflow still running",
			edit:        func(s *schedulepb.Schedule) { s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_SKIP },
			disturb:     func(d *schedulertest.Driver) { d.Step(); d.Step() },
			wantStarted: 10,
		},
		{
			name:        "buffer all, backlog behind a running workflow",
			edit:        func(s *schedulepb.Schedule) { s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL },
			disturb:     func(d *schedulertest.Driver) { d.Step(); d.Step(); d.Step(); _ = d.TriggerImmediately() },
			wantStarted: 10,
		},
		{
			name: "paused with a deferred manual trigger",
			edit: func(s *schedulepb.Schedule) { s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE },
			disturb: func(d *schedulertest.Driver) {
				d.Step()
				_ = d.Pause()
				_ = d.TriggerImmediately()
				d.Step()
			},
			wantStarted: 10,
		},
		{
			name: "created paused",
			edit: func(s *schedulepb.Schedule) { s.State.Paused = true },
			disturb: func(d *schedulertest.Driver) {
				d.Step()
				d.Step()
			},
			wantStarted: 10,
		},
		{
			name: "jittered",
			edit: func(s *schedulepb.Schedule) { s.Spec.Jitter = durationpb.New(30 * time.Second) },
			disturb: func(d *schedulertest.Driver) {
				d.Step()
				d.Wait(20 * time.Second)
			},
			wantStarted: -1,
		},
		{
			name: "limited actions run out and the schedule closes",
			edit: func(s *schedulepb.Schedule) {
				s.State.LimitedActions = true
				s.State.RemainingActions = 3
			},
			disturb:     func(d *schedulertest.Driver) { d.Step() },
			wantStarted: -1,
			wantClosed:  true,
		},
		{
			name:        "one shot closes after its action",
			edit:        func(s *schedulepb.Schedule) { *s = *oneShotSchedule(drainStart, 5*time.Minute) },
			disturb:     func(*schedulertest.Driver) {},
			wantStarted: 1,
			wantClosed:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := schedulertest.DefaultSchedule()
			tc.edit(s)
			d := schedulertest.NewDriver(t,
				schedulertest.WithStartTime(drainStart),
				schedulertest.WithSchedule(s),
				schedulertest.WithConfig(configWith(func(tw *scheduler.Tweakables) { tw.IdleTime = idle })),
				schedulertest.WithAfterStep(schedulertest.CheckInvariantsHook(t)),
			)
			tc.disturb(d)

			// DefaultInterval is one minute; ten actions fall in a ten minute window.
			horizon := 10 * schedulertest.DefaultInterval
			if tc.wantClosed {
				horizon = 2 * idle
			}
			res := d.Drain(horizon)

			require.Empty(t, schedulertest.CheckDrained(res))
			require.Equal(t, tc.wantClosed, res.After.Closed)
			if tc.wantStarted >= 0 {
				require.Len(t, res.ExpectedWorkflowIDs, tc.wantStarted)
			}
			require.NotEmpty(t, res.After.StartedWorkflowIDs)
		})
	}
}

// A patch stamps Info.UpdateTime, and the generator then lifts its high-water mark to it.
// Landing between an action's nominal and jittered time, that skips the action. V1 does not.
func patchInsideJitterWindow(t *testing.T, patch func(*schedulertest.Driver) error) *schedulertest.Driver {
	t.Helper()
	s := schedulertest.DefaultSchedule()
	s.Spec.Interval[0].Interval = durationpb.New(15 * time.Minute)
	s.Spec.Jitter = durationpb.New(10 * time.Minute)
	s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	d := schedulertest.NewDriver(t,
		schedulertest.WithStartTime(drainStart),
		schedulertest.WithSchedule(s),
		schedulertest.WithAfterStep(schedulertest.CheckInvariantsHook(t)),
	)

	// Stops one millisecond short of the 00:15 action's jittered fire time.
	d.Wait(time.Hour)
	require.Greater(t, d.Now(), drainStart.Add(15*time.Minute), "precondition: the fire time must follow the nominal time")
	require.Less(t, d.Now(), drainStart.Add(25*time.Minute))
	require.NoError(t, patch(d))
	return d
}

var jitterWindowPatches = map[string]func(*schedulertest.Driver) error{
	"unpause": (*schedulertest.Driver).Unpause,
	"trigger": (*schedulertest.Driver).TriggerImmediately,
}

func TestDrain_PatchBetweenNominalAndJitteredTime(t *testing.T) {
	t.Skip("known bug: a patch between an action's nominal and jittered fire time drops the action")

	for name, patch := range jitterWindowPatches {
		t.Run(name, func(t *testing.T) {
			d := patchInsideJitterWindow(t, patch)
			for range 4 {
				d.Step()
			}
			require.Contains(t, d.Snapshot().StartedWorkflowIDs, "scheduled-wf-2020-01-01T00:15:00Z")
		})
	}
}

// Pins that the drain catches the bug above. Once the bug is fixed this fails:
// delete it along with tolerateKnownBugPatchSkipsJitteredAction.
func TestDrain_DetectsActionDroppedByPatch(t *testing.T) {
	for name, patch := range jitterWindowPatches {
		t.Run(name, func(t *testing.T) {
			d := patchInsideJitterWindow(t, patch)

			require.Empty(t, schedulertest.CheckDrained(d.Drain(time.Hour)), "the default drain excuses the known bug")

			d = patchInsideJitterWindow(t, patch)
			schedulertest.StrictDrain(t)
			got := schedulertest.CheckDrained(d.Drain(time.Hour))
			require.Equal(t, []string{"drain-missed-action"}, violationNames(got))
			require.Contains(t, got[0].Message, "scheduled-wf-2020-01-01T00:15:00Z")
		})
	}
}

func TestCheckDrained(t *testing.T) {
	set := func(ids ...string) map[string]struct{} {
		m := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			m[id] = struct{}{}
		}
		return m
	}
	now := drainStart.Add(time.Hour)

	cases := []struct {
		name string
		res  schedulertest.DrainResult
		want []string
	}{
		{
			name: "every expected action started",
			res: schedulertest.DrainResult{
				ExpectedWorkflowIDs: []string{"a", "b"},
				After:               schedulertest.Snapshot{Now: now, HasPendingTask: true, StartedWorkflowIDs: set("a", "b", "c")},
			},
		},
		{
			name: "expected action never started",
			res: schedulertest.DrainResult{
				ExpectedWorkflowIDs: []string{"a", "b"},
				After:               schedulertest.Snapshot{Now: now, HasPendingTask: true, StartedWorkflowIDs: set("a")},
			},
			want: []string{"drain-missed-action"},
		},
		{
			name: "limited schedule ran out of actions",
			res: schedulertest.DrainResult{
				ExpectedWorkflowIDs: []string{"a", "b"},
				Before:              schedulertest.Snapshot{LimitedActions: true, RemainingActions: 1},
				After:               schedulertest.Snapshot{Now: now, LimitedActions: true, StartedWorkflowIDs: set("a")},
			},
		},
		{
			name: "limited schedule stopped with actions remaining",
			res: schedulertest.DrainResult{
				ExpectedWorkflowIDs: []string{"a", "b"},
				Before:              schedulertest.Snapshot{LimitedActions: true, RemainingActions: 5},
				After:               schedulertest.Snapshot{Now: now, LimitedActions: true, RemainingActions: 4, StartedWorkflowIDs: set("a")},
			},
			want: []string{"drain-missed-action"},
		},
		{
			name: "start still buffered",
			res: schedulertest.DrainResult{
				After: schedulertest.Snapshot{Now: now, HasPendingTask: true, PendingStarts: set("req"), DeferredStarts: 1},
			},
			want: []string{"drain-stranded-start"},
		},
		{
			name: "workflow still counted as running",
			res: schedulertest.DrainResult{
				After: schedulertest.Snapshot{Now: now, HasPendingTask: true, RunningWorkflows: 1},
			},
			want: []string{"drain-phantom-running"},
		},
		{
			name: "exhausted schedule never closed",
			res: schedulertest.DrainResult{
				SpecExhausted: true,
				IdleTime:      time.Hour,
				Horizon:       2 * time.Hour,
				After:         schedulertest.Snapshot{Now: now, HasPendingTask: true},
			},
			want: []string{"drain-never-closed"},
		},
		{
			name: "exhausted schedule held open by a backfill",
			res: schedulertest.DrainResult{
				SpecExhausted: true,
				IdleTime:      time.Hour,
				Horizon:       2 * time.Hour,
				After:         schedulertest.Snapshot{Now: now, IsHeldOpen: true, BackfillerCount: 1},
			},
		},
		{
			name: "horizon shorter than the idle time proves nothing",
			res: schedulertest.DrainResult{
				SpecExhausted: true,
				IdleTime:      time.Hour,
				Horizon:       time.Minute,
				After:         schedulertest.Snapshot{Now: now, HasPendingTask: true},
			},
		},
		{
			name: "idle deadline passed without closing",
			res: schedulertest.DrainResult{
				After: schedulertest.Snapshot{Now: now, HasPendingTask: true, IdleCloseTime: now.Add(-time.Minute)},
			},
			want: []string{"drain-idle-overdue"},
		},
		{
			name: "drain ran out of steps",
			res: schedulertest.DrainResult{
				Truncated: true,
				After:     schedulertest.Snapshot{Now: now, HasPendingTask: true},
			},
			want: []string{"drain-livelock"},
		},
		{
			name: "migrating schedule hands its work to V1",
			res: schedulertest.DrainResult{
				ExpectedWorkflowIDs: []string{"a"},
				After:               schedulertest.Snapshot{Now: now, Migrating: true, PendingStarts: set("req")},
			},
		},
		{
			name: "sentinel takes no actions",
			res: schedulertest.DrainResult{
				ExpectedWorkflowIDs: []string{"a"},
				After:               schedulertest.Snapshot{Now: now, IsSentinel: true},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, uniq(violationNames(schedulertest.CheckDrained(tc.res))))
		})
	}
}
