package schedulertest_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The V1 workflow start fails twice; the migrate task is retried and hands over once.
func TestMigration_ToV1RetriesUntilTheWorkflowStarts(t *testing.T) {
	d, violations := newFaultDriver(t, func(s *schedulepb.Schedule) {
		s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL
	})
	d.Step()
	d.Step()
	before := d.Snapshot()
	require.Equal(t, 1, before.RunningWorkflows)
	require.Len(t, before.PendingStarts, 1)

	require.NoError(t, d.MigrateToWorkflow())
	d.InjectLegacyStartFault()
	d.InjectLegacyStartFault()
	require.Error(t, d.Pause(), "a migrating schedule rejects patches")
	_, quiescent := d.RunToQuiescence(20)
	require.True(t, quiescent)

	after := d.Snapshot()
	require.True(t, after.Closed)
	require.Empty(t, *violations)
	require.Equal(t, before.ServerStarted, after.ServerStarted, "V2 starts nothing while handing off")

	exports := d.MigrationExports()
	require.Len(t, exports, 1)
	args := exports[0]
	require.False(t, args.GetSchedule().GetState().GetPaused(), "V1 gets the customer's pause state, not the migration's")
	require.Len(t, args.GetInfo().GetRunningWorkflows(), 1)
	require.Len(t, args.GetState().GetBufferedStarts(), 1)
	require.Contains(t, before.PendingStarts, args.GetState().GetBufferedStarts()[0].GetRequestId())
}

// V1 hands over a workflow it started. V2 learns its fate from Describe, or
// attaches a callback and waits; either way the schedule then carries on.
func TestMigration_FromV1ResolvesRunningWorkflow(t *testing.T) {
	now := faultStart.Add(10 * time.Minute)
	running := &commonpb.WorkflowExecution{WorkflowId: "scheduled-wf-2020-01-01T00:09:00Z", RunId: "v1-run"}

	cases := []struct {
		name string
		// Outcomes of successive Describe calls.
		describe    []schedulertest.DescribeOutcome
		attachFault bool
		// Whether the workflow is still running once the callbacks task settles.
		wantRunning bool
	}{
		{name: "already completed", describe: []schedulertest.DescribeOutcome{schedulertest.DescribeCompleted}},
		{name: "already failed", describe: []schedulertest.DescribeOutcome{schedulertest.DescribeFailed}},
		{name: "not found", describe: []schedulertest.DescribeOutcome{schedulertest.DescribeNotFound}},
		{name: "still running", describe: []schedulertest.DescribeOutcome{schedulertest.DescribeRunning}, wantRunning: true},
		{
			name:     "describe unavailable, then completed",
			describe: []schedulertest.DescribeOutcome{schedulertest.DescribeUnavailable, schedulertest.DescribeCompleted},
		},
		{
			name:        "attach fails, then succeeds",
			describe:    []schedulertest.DescribeOutcome{schedulertest.DescribeRunning, schedulertest.DescribeRunning},
			attachFault: true,
			wantRunning: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sched := schedulertest.DefaultSchedule()
			sched.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
			req := migration.LegacyToCreateFromMigrationStateRequest(
				sched,
				&schedulepb.ScheduleInfo{
					CreateTime:       timestamppb.New(faultStart),
					RunningWorkflows: []*commonpb.WorkflowExecution{running},
				},
				&schedulespb.InternalState{
					Namespace:         schedulertest.Namespace,
					NamespaceId:       schedulertest.NamespaceID,
					ScheduleId:        schedulertest.ScheduleID,
					ConflictToken:     1,
					LastProcessedTime: timestamppb.New(now),
					// Deferred behind the running workflow.
					BufferedStarts: []*schedulespb.BufferedStart{{
						NominalTime: timestamppb.New(now),
						ActualTime:  timestamppb.New(now),
					}},
				},
				nil, nil, now,
			)

			var violations []schedulertest.Violation
			d := schedulertest.NewDriverFromMigration(t, req,
				schedulertest.WithStartTime(now),
				schedulertest.WithAfterStep(collectViolations(&violations)),
			)
			for _, outcome := range tc.describe {
				d.InjectDescribeOutcome(outcome)
			}
			if tc.attachFault {
				d.InjectAttachFault()
			}

			for d.StepSideEffect() {
			}
			snap := d.Snapshot()
			if tc.wantRunning {
				require.Equal(t, 1, snap.RunningWorkflows)
				require.Len(t, snap.PendingStarts, 1, "the buffered start waits for the running workflow")
				require.True(t, d.CompleteWorkflow(), "the attached callback delivers the completion")
				for d.StepSideEffect() {
				}
				snap = d.Snapshot()
			}
			require.Contains(t, snap.StartedWorkflowIDs, "scheduled-wf-2020-01-01T00:10:00Z",
				"the start V1 buffered runs once the workflow V1 started is out of the way")
			require.Less(t, d.Now(), now.Add(schedulertest.DefaultInterval), "without waiting for the next action")

			res := d.Drain(10 * time.Minute)
			require.Empty(t, violations)
			require.Empty(t, schedulertest.CheckDrained(res))
		})
	}
}
