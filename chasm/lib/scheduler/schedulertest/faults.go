package schedulertest

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// StartFault is one way a StartWorkflowExecution RPC can go wrong.
type StartFault int

const (
	// StartUnavailable fails the RPC with a transient error; nothing started.
	StartUnavailable StartFault = iota + 1
	// StartRateLimited fails the RPC with a transient ResourceExhausted; nothing started.
	StartRateLimited
	// StartBusyWorkflow fails the RPC with the busy-workflow ResourceExhausted; nothing started.
	StartBusyWorkflow
	// StartAlreadyStarted fails the RPC because a workflow with that ID is
	// already running. Not retried: the start is dropped.
	StartAlreadyStarted
	// StartInvalid fails the RPC with a non-retryable error. The start is dropped.
	StartInvalid
	// StartLostResponse starts the workflow, then loses the response: the
	// scheduler sees a deadline error for a workflow that is in fact running.
	StartLostResponse
	// StartCompletesFirst starts the workflow and delivers its completion
	// callback before the RPC returns, so the callback reaches the scheduler
	// ahead of the start's own result.
	StartCompletesFirst
)

func (f StartFault) String() string {
	switch f {
	case StartUnavailable:
		return "unavailable"
	case StartRateLimited:
		return "rateLimited"
	case StartBusyWorkflow:
		return "busyWorkflow"
	case StartAlreadyStarted:
		return "alreadyStarted"
	case StartInvalid:
		return "invalid"
	case StartLostResponse:
		return "lostResponse"
	case StartCompletesFirst:
		return "completesFirst"
	default:
		return "none"
	}
}

// StartFaults lists every StartFault, for tests that draw one at random.
var StartFaults = []StartFault{
	StartUnavailable, StartRateLimited, StartBusyWorkflow, StartAlreadyStarted,
	StartInvalid, StartLostResponse, StartCompletesFirst,
}

type startFaultKind int

const (
	startFaultNone startFaultKind = iota
	startFaultError
	startFaultLostResponse
	startFaultCompletesFirst
)

type startFault struct {
	kind startFaultKind
	err  error
}

// startsWorkflow reports whether the server starts the workflow despite the fault.
func (f startFault) startsWorkflow() bool {
	return f.kind != startFaultError
}

func (f StartFault) resolve() startFault {
	switch f {
	case StartUnavailable:
		return startFault{startFaultError, serviceerror.NewUnavailable("injected: unavailable")}
	case StartRateLimited:
		return startFault{startFaultError, &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "injected: rate limited",
		}}
	case StartBusyWorkflow:
		return startFault{startFaultError, &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "injected: busy workflow",
		}}
	case StartAlreadyStarted:
		return startFault{startFaultError, serviceerror.NewWorkflowExecutionAlreadyStarted("injected: already started", "other-request", "other-run")}
	case StartInvalid:
		return startFault{startFaultError, serviceerror.NewInvalidArgument("injected: invalid")}
	case StartLostResponse:
		return startFault{startFaultLostResponse, context.DeadlineExceeded}
	case StartCompletesFirst:
		return startFault{kind: startFaultCompletesFirst}
	default:
		return startFault{}
	}
}

// faultState is the queue of injected faults the mock clients consume. Each
// queued fault applies to exactly one RPC, in order.
type faultState struct {
	// mu is the driver's rpcMu; the start stub already holds it when it takes a fault.
	mu         *sync.Mutex
	startQueue []startFault
	stopQueue  []error
	// serverStarted holds the request ID of every start the server accepted,
	// whether or not the scheduler ever saw the response.
	serverStarted map[string]struct{}
	// lostResponses holds the request IDs whose start response was lost at least once.
	lostResponses map[string]struct{}
	// onStarted delivers a completion for a request from inside the start RPC.
	onStarted func(requestID string)
}

// takeStartFault pops the next start fault. The caller holds mu.
func (f *faultState) takeStartFault() startFault {
	if len(f.startQueue) == 0 {
		return startFault{}
	}
	next := f.startQueue[0]
	f.startQueue = f.startQueue[1:]
	return next
}

// takeStopFault pops the next terminate/cancel fault.
func (f *faultState) takeStopFault() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.stopQueue) == 0 {
		return nil
	}
	next := f.stopQueue[0]
	f.stopQueue = f.stopQueue[1:]
	return next
}

// InjectStartFault makes the next StartWorkflowExecution RPC that has no fault
// queued for it fail in the given way. Faults queue up, one per RPC.
func (d *Driver) InjectStartFault(fault StartFault) {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	d.faults.startQueue = append(d.faults.startQueue, fault.resolve())
}

// InjectStopFault makes the next terminate or cancel RPC fail with a transient error.
func (d *Driver) InjectStopFault() {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	d.faults.stopQueue = append(d.faults.stopQueue, serviceerror.NewUnavailable("injected: unavailable"))
}

// ClearFaults drops every fault that has not been consumed yet.
func (d *Driver) ClearFaults() {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	d.faults.startQueue = nil
	d.faults.stopQueue = nil
}

// completeDuringStart delivers a completion from inside the start RPC. The
// execute task issues its starts from concurrent goroutines, so deliveries are
// serialized here.
func (d *Driver) completeDuringStart(requestID string) {
	d.completeMu.Lock()
	defer d.completeMu.Unlock()
	if err := d.deliverCompletion(requestID, successOutcome); err != nil {
		d.T.Errorf("completion delivered during the start RPC failed: %v", err)
	}
}

// completionOutcome is how a scheduled workflow ended.
type completionOutcome int

const (
	successOutcome completionOutcome = iota
	failedOutcome
	canceledOutcome
	terminatedOutcome
	timedOutOutcome
)

func (o completionOutcome) completion(requestID string, closeTime time.Time) *persistencespb.ChasmNexusCompletion {
	completion := &persistencespb.ChasmNexusCompletion{
		RequestId: requestID,
		CloseTime: timestamppb.New(closeTime),
	}
	failure := &failurepb.Failure{Message: "injected"}
	switch o {
	case failedOutcome:
		failure.FailureInfo = &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{}}
	case canceledOutcome:
		failure.FailureInfo = &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}}
	case terminatedOutcome:
		failure.FailureInfo = &failurepb.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failurepb.TerminatedFailureInfo{}}
	case timedOutOutcome:
		failure.FailureInfo = &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{}}
	default:
		completion.Outcome = &persistencespb.ChasmNexusCompletion_Success{Success: &commonpb.Payload{}}
		return completion
	}
	completion.Outcome = &persistencespb.ChasmNexusCompletion_Failure{Failure: failure}
	return completion
}

// FailWorkflow delivers a failed completion for the oldest running workflow.
func (d *Driver) FailWorkflow() bool { return d.completeOldest(failedOutcome) }

// CancelWorkflow delivers a canceled completion for the oldest running workflow.
func (d *Driver) CancelWorkflow() bool { return d.completeOldest(canceledOutcome) }

// TerminateWorkflow delivers a terminated completion for the oldest running workflow.
func (d *Driver) TerminateWorkflow() bool { return d.completeOldest(terminatedOutcome) }

// TimeOutWorkflow delivers a timed-out completion for the oldest running workflow.
func (d *Driver) TimeOutWorkflow() bool { return d.completeOldest(timedOutOutcome) }

// RedeliverCompletion delivers a second completion for a workflow the schedule
// has already recorded as completed, as happens after a workflow reset. It
// returns false if the schedule retains no completed start.
func (d *Driver) RedeliverCompletion() bool {
	d.T.Helper()
	var requestID string
	d.ReadScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) {
		if s.Closed || s.IsSentinel() {
			return
		}
		for _, start := range s.Invoker.Get(ctx).GetBufferedStarts() {
			if start.GetCompleted() != nil {
				requestID = start.GetRequestId()
			}
		}
	})
	if requestID == "" {
		return false
	}
	return d.deliverStray(requestID)
}

// DeliverUnknownCompletion delivers a completion whose request ID the schedule
// has never heard of.
func (d *Driver) DeliverUnknownCompletion() bool {
	d.T.Helper()
	return d.deliverStray("unknown-request")
}

// DeliverEarlyCompletion delivers the completion of a workflow the scheduler
// does not yet know it started: the server accepted the start but the response
// was lost, so the start is still buffered awaiting a retry. It returns false
// if there is no such start.
func (d *Driver) DeliverEarlyCompletion() bool {
	d.T.Helper()
	d.rpcMu.Lock()
	serverStarted := maps.Clone(d.faults.serverStarted)
	d.rpcMu.Unlock()

	var pending *schedulespb.BufferedStart
	d.ReadScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) {
		if s.Closed || s.IsSentinel() {
			return
		}
		for _, start := range s.Invoker.Get(ctx).GetBufferedStarts() {
			if _, running := serverStarted[start.GetRequestId()]; running && start.GetRunId() == "" {
				pending = start
				return
			}
		}
	})
	if pending == nil {
		return false
	}
	return d.deliverStray(pending.GetRequestId())
}

func (d *Driver) deliverStray(requestID string) bool {
	d.T.Helper()
	if err := d.deliverCompletion(requestID, successOutcome); err != nil {
		d.T.Fatalf("stray completion for %q failed: %v", requestID, err)
	}
	if d.AfterStep != nil {
		d.AfterStep(d)
	}
	return true
}

// RedispatchSideEffect executes again a side-effect task this driver has
// already dispatched, as the queue does when a task is retried after its
// handler ran but before it was acknowledged. pick selects which one, modulo
// the number dispatched so far. It returns false if none has been dispatched.
func (d *Driver) RedispatchSideEffect(pick int) bool {
	d.T.Helper()
	if len(d.dispatchedOrder) == 0 {
		return false
	}
	d.executeSideEffect(d.dispatchedOrder[pick%len(d.dispatchedOrder)])
	return true
}

// executeSideEffect runs one physical side-effect task and commits.
func (d *Driver) executeSideEffect(task *tasks.ChasmTask) {
	d.T.Helper()
	actionsBefore := d.actionCount()
	execErr := d.node().ExecuteSideEffectTask(
		chasm.NewEngineContext(context.Background(), d.Engine),
		d.execKey,
		task,
		func(chasm.NodeBackend, chasm.Context, chasm.Component) error { return nil },
	)
	if execErr != nil {
		// A NotFound means the logical task was superseded/removed before
		// dispatch (the backend accumulates physical tasks append-only, so a
		// stale one can linger). Production drops these; so do we.
		if _, ok := errors.AsType[*serviceerror.NotFound](execErr); !ok {
			d.T.Fatalf("ExecuteSideEffectTask failed: %v", execErr)
		}
	}
	// Track the most actions any single side-effect task (i.e. one
	// InvokerExecuteTask) took, for the action-budget invariant.
	if taken := d.actionCount() - actionsBefore; taken > d.maxActionsObserved {
		d.maxActionsObserved = taken
	}
	if err := d.Engine.CloseTransaction(context.Background(), d.ref); err != nil {
		d.T.Fatalf("CloseTransaction after side-effect task failed: %v", err)
	}
	if d.AfterStep != nil {
		d.AfterStep(d)
	}
}
