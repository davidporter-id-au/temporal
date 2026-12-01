package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/mockapi/workflowservicemock/v1"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Workflow ID collisions between buffered starts are user-induced and must not
// count toward the alerted ScheduleActionErrors metric.
func TestSchedulerStartErrorMetrics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		err           error
		expectErrors  int
		expectRetried bool
	}{
		{
			name:          "already started",
			err:           serviceerror.NewWorkflowExecutionAlreadyStarted("already started", "", "other-run"),
			expectErrors:  0,
			expectRetried: false,
		},
		{
			// Shape returned by history's WorkflowIdReuseMinimalInterval check.
			name: "busy workflow",
			err: &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
				Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
				Message: "Too many starts for workflow wf. Time since last start: 724 ms",
			},
			expectErrors:  0,
			expectRetried: true,
		},
		{
			name:          "other resource exhausted",
			err:           &serviceerror.ResourceExhausted{Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT, Message: "APS limit"},
			expectErrors:  1,
			expectRetried: true,
		},
		{
			name:          "unavailable",
			err:           serviceerror.NewUnavailable("unavailable"),
			expectErrors:  1,
			expectRetried: true,
		},
		{
			name:          "invalid argument",
			err:           serviceerror.NewInvalidArgument("invalid"),
			expectErrors:  1,
			expectRetried: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sched := defaultSchedule()
			sched.Spec = &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}}}
			sched.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
			env := newSchedulerTestEngine(t, sched)
			recorder := metricstest.NewCaptureHandler()
			capture := recorder.StartCapture()
			defer recorder.StopCapture(capture)

			client := workflowservicemock.NewMockWorkflowServiceClient(gomock.NewController(t))
			client.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).Times(1).Return(nil, tc.err)
			handler := scheduler.NewInvokerExecuteTaskHandler(scheduler.InvokerTaskHandlerOptions{
				Config:         defaultConfig(),
				MetricsHandler: recorder,
				BaseLogger:     env.logger,
				FrontendClient: client,
			})

			tick := env.timeSource.Now().UTC().Truncate(time.Hour).Add(time.Hour)
			env.timeSource.Update(tick)
			_, err := env.engine.FirePureTasks(env.rootRef, tick)
			require.NoError(t, err)

			var invoker *scheduler.Invoker
			require.NoError(t, env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
				invoker = s.Invoker.Get(ctx)
				return nil
			}))
			_, err = chasmtest.ExecuteSideEffectTask(context.Background(), env.engine, invoker, handler,
				chasm.TaskAttributes{}, &schedulerpb.InvokerExecuteTask{})
			require.NoError(t, err)

			require.Len(t, capture.Snapshot()[metrics.ScheduleActionErrors.Name()], tc.expectErrors)
			require.Empty(t, capture.Snapshot()[metrics.ScheduleActionSuccess.Name()])
			require.NoError(t, env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
				starts := s.Invoker.Get(ctx).GetBufferedStarts()
				if tc.expectRetried {
					require.Len(t, starts, 1)
					require.Equal(t, int64(2), starts[0].GetAttempt())
				} else {
					require.Empty(t, starts)
				}
				return nil
			}))
		})
	}
}
