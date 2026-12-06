package scheduler

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCompletedResultFromNexusCompletion(t *testing.T) {
	closeTime := timestamppb.New(time.Now().UTC())
	tests := []struct {
		name       string
		completion *persistencespb.ChasmNexusCompletion
		wantStatus enumspb.WorkflowExecutionStatus
		wantErr    bool
	}{
		{name: "nil completion", wantErr: true},
		{
			name:       "missing outcome",
			completion: &persistencespb.ChasmNexusCompletion{CloseTime: closeTime},
			wantErr:    true,
		},
		{
			name: "missing failure",
			completion: &persistencespb.ChasmNexusCompletion{
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{},
			},
			wantErr: true,
		},
		{
			name: "success",
			completion: &persistencespb.ChasmNexusCompletion{
				Outcome:   &persistencespb.ChasmNexusCompletion_Success{Success: &commonpb.Payload{}},
				CloseTime: closeTime,
			},
			wantStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		},
		{
			name: "failure",
			completion: &persistencespb.ChasmNexusCompletion{
				Outcome:   &persistencespb.ChasmNexusCompletion_Failure{Failure: &failurepb.Failure{}},
				CloseTime: closeTime,
			},
			wantStatus: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		},
		{
			name: "canceled",
			completion: &persistencespb.ChasmNexusCompletion{
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{Failure: &failurepb.Failure{
					FailureInfo: &failurepb.Failure_CanceledFailureInfo{},
				}},
				CloseTime: closeTime,
			},
			wantStatus: enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
		},
		{
			name: "timed out",
			completion: &persistencespb.ChasmNexusCompletion{
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{Failure: &failurepb.Failure{
					FailureInfo: &failurepb.Failure_TimeoutFailureInfo{},
				}},
				CloseTime: closeTime,
			},
			wantStatus: enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
		},
		{
			name: "terminated",
			completion: &persistencespb.ChasmNexusCompletion{
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{Failure: &failurepb.Failure{
					FailureInfo: &failurepb.Failure_TerminatedFailureInfo{},
				}},
				CloseTime: closeTime,
			},
			wantStatus: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			completed, err := completedResultFromNexusCompletion(tt.completion)
			if tt.wantErr {
				var invalidArgument *serviceerror.InvalidArgument
				require.ErrorAs(t, err, &invalidArgument)
				require.Nil(t, completed)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantStatus, completed.GetStatus())
			require.Equal(t, closeTime, completed.GetCloseTime())
		})
	}
}

func TestCompletedResultFromWorkflowInfo(t *testing.T) {
	closeTime := timestamppb.New(time.Now().UTC())
	tests := []struct {
		name      string
		status    enumspb.WorkflowExecutionStatus
		completed bool
		wantErr   bool
	}{
		{name: "unspecified", status: enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED, wantErr: true},
		{name: "running", status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
		{name: "completed", status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, completed: true},
		{name: "failed", status: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, completed: true},
		{name: "canceled", status: enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, completed: true},
		{name: "terminated", status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, completed: true},
		{name: "continued as new", status: enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW},
		{name: "timed out", status: enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, completed: true},
		{name: "paused", status: enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED},
		{name: "unknown", status: enumspb.WorkflowExecutionStatus(999), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			completed, err := completedResultFromWorkflowInfo(&workflowpb.WorkflowExecutionInfo{
				Status:    tt.status,
				CloseTime: closeTime,
			})
			if tt.wantErr {
				require.Error(t, err)
				require.Nil(t, completed)
				return
			}
			require.NoError(t, err)
			if !tt.completed {
				require.Nil(t, completed)
				return
			}
			require.Equal(t, tt.status, completed.GetStatus())
			require.Equal(t, closeTime, completed.GetCloseTime())
		})
	}
}

func TestCompletionCheckSchedule(t *testing.T) {
	startTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	running := &schedulespb.BufferedStart{
		RunId:       "run",
		StartTime:   timestamppb.New(startTime),
		HasCallback: true,
	}

	// The gap doubles from 10 minutes until it would pass 8 hours, then holds.
	var offsets []time.Duration
	at := startTime
	for range 10 {
		at = nextCompletionCheck(running, at)
		offsets = append(offsets, at.Sub(startTime))
	}
	require.Equal(t, []time.Duration{
		10 * time.Minute, 20 * time.Minute, 40 * time.Minute, 80 * time.Minute,
		160 * time.Minute, 320 * time.Minute, 640 * time.Minute,
		640*time.Minute + 8*time.Hour, 640*time.Minute + 16*time.Hour, 640*time.Minute + 24*time.Hour,
	}, offsets)

	// A check far in the future is found without walking every gap.
	year := startTime.Add(365 * 24 * time.Hour)
	next := nextCompletionCheck(running, year)
	require.True(t, next.After(year))
	require.LessOrEqual(t, next.Sub(year), completionCheckMaxGap)
	require.True(t, isCompletionCheckDue(running, next))

	// A task is matched to its start by its scheduled time, within the tolerance.
	check := startTime.Add(40 * time.Minute)
	require.True(t, isCompletionCheckDue(running, check))
	require.True(t, isCompletionCheckDue(running, check.Add(time.Millisecond)))
	require.True(t, isCompletionCheckDue(running, check.Add(-completionCheckTolerance)))
	require.False(t, isCompletionCheckDue(running, check.Add(2*completionCheckTolerance)))
	require.False(t, isCompletionCheckDue(running, startTime.Add(30*time.Minute)))

	// Only a started, uncompleted start with a callback is checked.
	for name, edit := range map[string]func(*schedulespb.BufferedStart){
		"not started": func(s *schedulespb.BufferedStart) { s.RunId = "" },
		"completed":   func(s *schedulespb.BufferedStart) { s.Completed = &schedulespb.CompletedResult{} },
		"no callback": func(s *schedulespb.BufferedStart) { s.HasCallback = false },
	} {
		start := common.CloneProto(running)
		edit(start)
		require.False(t, isCompletionCheckDue(start, check), name)
	}

	// A start migrated from V1 without a start time is checked from its scheduled time.
	migrated := &schedulespb.BufferedStart{RunId: "run", ActualTime: timestamppb.New(startTime), HasCallback: true}
	require.Equal(t, startTime.Add(10*time.Minute), nextCompletionCheck(migrated, startTime))
}

func TestResolveCompletionCheck(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	closedAt := func(ago time.Duration) *watchResult {
		return &watchResult{
			completed: &schedulespb.CompletedResult{
				Status:    enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
				CloseTime: timestamppb.New(now.Add(-ago)),
			},
			reason: reasonReattachAlreadyClosed,
		}
	}

	outcome, completed := resolveCompletionCheck(&watchResult{reason: reasonNone}, nil, now)
	require.Equal(t, outcomeCheckRunning, outcome)
	require.Nil(t, completed)

	outcome, completed = resolveCompletionCheck(closedAt(completionCheckGracePeriod-time.Second), nil, now)
	require.Equal(t, outcomeCheckAwaitingCallback, outcome)
	require.Nil(t, completed)

	outcome, completed = resolveCompletionCheck(closedAt(completionCheckGracePeriod), nil, now)
	require.Equal(t, outcomeCheckRecovered, outcome)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, completed.GetStatus())
	require.Equal(t, now.Add(-completionCheckGracePeriod), completed.GetCloseTime().AsTime())

	// A workflow that no longer exists has no callback left to wait for.
	gone := &watchResult{
		completed: &schedulespb.CompletedResult{Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, CloseTime: timestamppb.Now()},
		reason:    reasonReattachNotFound,
	}
	outcome, completed = resolveCompletionCheck(gone, nil, now)
	require.Equal(t, outcomeCheckRecovered, outcome)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, completed.GetStatus())
	require.Equal(t, now, completed.GetCloseTime().AsTime())

	outcome, completed = resolveCompletionCheck(nil, serviceerror.NewUnavailable("unavailable"), now)
	require.Equal(t, outcomeCheckError, outcome)
	require.Nil(t, completed)

	outcome, completed = resolveCompletionCheck(nil, nil, now)
	require.Empty(t, outcome, "checks are disabled")
	require.Nil(t, completed)
}
