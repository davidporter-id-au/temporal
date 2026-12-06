package scheduler

import (
	"fmt"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/internal"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
)

const (
	callbackIgnoredUnrecognizedRequest metrics.ReasonString = "unrecognized_request_id"
	callbackIgnoredAlreadyCompleted    metrics.ReasonString = "already_completed"
	callbackIgnoredStartNotRecorded    metrics.ReasonString = "start_not_recorded"
)

var _ chasm.NexusCompletionHandler = &Scheduler{}

// completedResultFromNexusCompletion restores the workflow status represented by
// a Nexus completion's success/failure union. This preserves the status model used
// by the V1 watcher: success is COMPLETED, while failure details distinguish
// CANCELED, TIMED_OUT, and TERMINATED from a generic FAILED result.
func completedResultFromNexusCompletion(
	info *persistencespb.ChasmNexusCompletion,
) (*schedulespb.CompletedResult, error) {
	var status enumspb.WorkflowExecutionStatus
	switch outcome := info.GetOutcome().(type) {
	case *persistencespb.ChasmNexusCompletion_Failure:
		if outcome.Failure == nil {
			return nil, serviceerror.NewInvalidArgument("invalid completion failure")
		}
		switch outcome.Failure.FailureInfo.(type) {
		case *failurepb.Failure_CanceledFailureInfo:
			status = enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED
		case *failurepb.Failure_TimeoutFailureInfo:
			status = enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
		case *failurepb.Failure_TerminatedFailureInfo:
			status = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
		default:
			status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
		}
	case *persistencespb.ChasmNexusCompletion_Success:
		status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	default:
		return nil, serviceerror.NewInvalidArgument("invalid completion outcome")
	}
	return &schedulespb.CompletedResult{
		Status:    status,
		CloseTime: info.GetCloseTime(),
	}, nil
}

// completedResultFromWorkflowInfo applies the V1 watcher semantics to a status
// returned by Describe. RUNNING and PAUSED still occupy the schedule's overlap
// slot, so neither is an action completion. A non-nil result represents one of
// the five final workflow statuses handled by the V1 watcher.
func completedResultFromWorkflowInfo(
	wfInfo *workflowpb.WorkflowExecutionInfo,
) (*schedulespb.CompletedResult, error) {
	status := wfInfo.GetStatus()
	switch status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
		// CONSIDER(scheduler): Callback reattachment does not yet follow a
		// continued-as-new chain. If its successor closes before callback attachment,
		// the buffered start remains incomplete and the callbacks task retries until
		// its retry limit.
		enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
		return nil, nil
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return &schedulespb.CompletedResult{
			Status:    status,
			CloseTime: wfInfo.GetCloseTime(),
		}, nil
	default:
		return nil, fmt.Errorf("unexpected workflow execution status: %s", status)
	}
}

func (s *Scheduler) recordIgnoredCallback(
	ctx chasm.MutableContext,
	metricsHandler metrics.Handler,
	requestID string,
	reason metrics.ReasonString,
	message string,
) {
	s.getOrCreateEventLog(ctx).LogEvent(ctx, fmt.Sprintf("%s: %s", message, requestID))
	ctx.Logger().Warn(message, tag.RequestID(requestID), tag.ScheduleID(s.ScheduleId))
	metricsHandler.Counter(metrics.ScheduleCallbackIgnored.Name()).Record(1, metrics.ReasonTag(reason))
}

// HandleNexusCompletion allows Scheduler to record workflow completions from
// workflows started by the same scheduler tree's Invoker.
func (s *Scheduler) HandleNexusCompletion(
	ctx chasm.MutableContext,
	info *persistencespb.ChasmNexusCompletion,
) error {
	invoker := s.Invoker.Get(ctx)
	metricsHandler := newTaggedMetricsHandler(ctx.MetricsHandler(), s)

	var start *schedulespb.BufferedStart
	for _, bufferedStart := range invoker.GetBufferedStarts() {
		if bufferedStart.GetRequestId() == info.RequestId {
			start = bufferedStart
			break
		}
	}
	if start == nil {
		// Missing request IDs are expected for start-only ALLOW_ALL actions because
		// their callbacks remain attached for rolling-upgrade compatibility.
		// TODO: Restore warning and event logging once those callbacks can be safely omitted.
		metricsHandler.Counter(metrics.ScheduleCallbackIgnored.Name()).Record(
			1,
			metrics.ReasonTag(callbackIgnoredUnrecognizedRequest),
		)
		return nil
	}
	if !internal.TracksCompletionResult(start.GetOverlapPolicy()) && start.GetRunId() == "" {
		// A callback can beat the start RPC response. Preserve the pending entry
		// until that response records its identity and action count.
		metricsHandler.Counter(metrics.ScheduleCallbackIgnored.Name()).Record(
			1,
			metrics.ReasonTag(callbackIgnoredStartNotRecorded),
		)
		return nil
	}
	if start.GetCompleted() != nil {
		// Completion callbacks may be validly redelivered, for example after a workflow reset.
		// Preserve state but keep the duplicate observable through the log and metric.
		s.recordIgnoredCallback(
			ctx,
			metricsHandler,
			info.RequestId,
			callbackIgnoredAlreadyCompleted,
			"handled Nexus completion for an already-completed buffered start",
		)
		return nil
	}
	// Record how long it took for the callback to arrive after the action completed.
	// Use ctx.Now instead of time.Since to use a consistent time source across nodes,
	// and clamp to zero in case of clock skew.
	if closeTime := info.GetCloseTime().AsTime(); !closeTime.IsZero() {
		latency := max(0, ctx.Now(s).Sub(closeTime))
		metricsHandler.Timer(metrics.ScheduleCallbackLatency.Name()).Record(latency)
	}

	// TODO - also record payload sizes once we have metrics wired into CHASM context.
	completed, err := completedResultFromNexusCompletion(info)
	if err != nil {
		return err
	}
	s.completeAction(ctx, info.RequestId, completed, info)
	s.Generator.Get(ctx).Generate(ctx)

	return nil
}

// completeAction records a buffered start's completion and reports whether a
// matching incomplete start was found. When outcome is nil, completion
// metadata came from Describe and payload-derived last-completion state is
// deliberately left unchanged.
func (s *Scheduler) completeAction(
	ctx chasm.MutableContext,
	requestID string,
	completed *schedulespb.CompletedResult,
	outcome *persistencespb.ChasmNexusCompletion,
) bool {
	invoker := s.Invoker.Get(ctx)
	var start *schedulespb.BufferedStart
	for _, bufferedStart := range invoker.BufferedStarts {
		if bufferedStart.RequestId == requestID && bufferedStart.Completed == nil {
			start = bufferedStart
			break
		}
	}
	if start == nil {
		ctx.Logger().Error(
			"failed to complete action because its buffered start was not found or was already completed",
			tag.RequestID(requestID),
			tag.ScheduleID(s.ScheduleId),
		)
		return false
	}
	workflowID := start.GetWorkflowId()
	tracksCompletionResult := internal.TracksCompletionResult(start.GetOverlapPolicy())

	if outcome != nil && tracksCompletionResult {
		switch outcome := outcome.Outcome.(type) {
		case *persistencespb.ChasmNexusCompletion_Failure:
			previousResult := s.LastCompletionResult.Get(ctx)
			s.LastCompletionResult = chasm.NewDataField(ctx, &schedulerpb.LastCompletionResult{Failure: outcome.Failure, Success: previousResult.Success})
		case *persistencespb.ChasmNexusCompletion_Success:
			// Any success clears the failure. A no-result workflow arrives as an empty
			// payload and clears the previous result (unlike V1, which keeps it).
			success := outcome.Success
			if internal.IsEmptyPayload(success) {
				success = nil
			}
			s.LastCompletionResult = chasm.NewDataField(ctx, &schedulerpb.LastCompletionResult{Success: success})
		default:
		}
	}

	if shouldPauseOnFailure(
		completed.Status,
		tracksCompletionResult,
		s.Schedule.Policies.PauseOnFailure,
		s.Schedule.State.Paused,
	) {
		s.Schedule.State.Paused = true
		s.Schedule.State.Notes = fmt.Sprintf("paused, workflow %s: %s", strings.ToLower(completed.Status.String()), workflowID)
		s.updateConflictToken()
	}
	start.HasCallback = true
	invoker.recordCompletedAction(ctx, completed, requestID)
	return true
}

func shouldPauseOnFailure(
	status enumspb.WorkflowExecutionStatus,
	tracksCompletionResult bool,
	pauseOnFailureEnabled bool,
	currentlyPaused bool,
) bool {
	return tracksCompletionResult &&
		(status == enumspb.WORKFLOW_EXECUTION_STATUS_FAILED ||
			status == enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT) &&
		pauseOnFailureEnabled &&
		!currentlyPaused
}

// A completion check describes a workflow the schedule still counts as running.
// Completions normally arrive as Nexus callbacks; the check is the fallback for
// a callback that is never applied, which would otherwise leave the schedule
// waiting on that workflow forever.
//
// Checks for a start run at fixed offsets from its start time: the initial
// delay, doubling until the gap reaches the maximum, then at that gap. The
// offsets are constants rather than configuration because a pending check task
// is matched to its start by its scheduled time alone (see
// isCompletionCheckDue): changing them would orphan the tasks already armed.
const (
	completionCheckInitialDelay = 10 * time.Minute
	completionCheckMaxGap       = 8 * time.Hour
	// completionCheckGracePeriod is how long after a workflow closes its
	// callback is given to arrive. Recording the completion from a describe
	// loses the result payload, so the callback is preferred while it may still
	// be in flight.
	completionCheckGracePeriod = 5 * time.Minute
	// completionCheckTolerance absorbs the precision lost, and any small delay
	// added, between arming a check task and reading its scheduled time back.
	completionCheckTolerance = time.Second
)

// awaitsCompletion reports whether start is a started workflow whose completion
// the schedule is waiting for through an attached callback.
func awaitsCompletion(start *schedulespb.BufferedStart) bool {
	return start.GetHasCallback() && start.GetRunId() != "" && start.GetCompleted() == nil
}

// nextCompletionCheck returns the first check time for start that is after the
// given time.
func nextCompletionCheck(start *schedulespb.BufferedStart, after time.Time) time.Time {
	// Starts migrated from V1 may not carry a start time.
	base := start.GetActualTime().AsTime()
	if start.GetStartTime() != nil {
		base = start.GetStartTime().AsTime()
	}

	offset := completionCheckInitialDelay
	for !base.Add(offset).After(after) {
		if offset >= completionCheckMaxGap {
			gaps := after.Sub(base.Add(offset))/completionCheckMaxGap + 1
			offset += gaps * completionCheckMaxGap
			break
		}
		offset += min(offset, completionCheckMaxGap)
	}
	return base.Add(offset)
}

// isCompletionCheckDue reports whether a check task scheduled at the given time
// is one of start's checks. This is what ties a task to its start: a task armed
// for a start that has since completed matches nothing and is dropped.
func isCompletionCheckDue(start *schedulespb.BufferedStart, scheduledTime time.Time) bool {
	if !awaitsCompletion(start) {
		return false
	}
	next := nextCompletionCheck(start, scheduledTime.Add(-completionCheckTolerance))
	return !next.After(scheduledTime.Add(completionCheckTolerance))
}

// armCompletionChecks schedules the next completion check after the given time
// for each start. Starts whose next checks coincide share one task.
func (s *Scheduler) armCompletionChecks(
	ctx chasm.MutableContext,
	after time.Time,
	starts ...*schedulespb.BufferedStart,
) {
	times := make([]time.Time, 0, len(starts))
	for _, start := range starts {
		times = append(times, nextCompletionCheck(start, after))
	}
	slices.SortFunc(times, time.Time.Compare)

	var armed time.Time
	for _, t := range times {
		if !armed.IsZero() && t.Sub(armed) <= completionCheckTolerance {
			continue
		}
		armed = t
		ctx.AddTask(s, chasm.TaskAttributes{ScheduledTime: t}, &schedulerpb.SchedulerCallbacksTask{})
	}
}
