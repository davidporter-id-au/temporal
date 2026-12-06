package schedulertest

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/common/sdk"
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
	// attached holds the request IDs of V1-started workflows that had a
	// completion callback attached after migration.
	attached map[string]struct{}
	// attachQueue, describeQueue and legacyQueue fault the callback attach,
	// describe and V1-workflow start RPCs, one entry per RPC.
	attachQueue   []error
	describeQueue []describeOutcome
	legacyQueue   []error
	// legacyStarts records every V1 scheduler workflow start the server accepted.
	legacyStarts []*historyservice.StartWorkflowExecutionRequest
	// describeCalls counts DescribeWorkflowExecution RPCs.
	describeCalls int
	// closed records, by run ID, every workflow the driver has closed: its
	// completion was delivered, or dropped. Describe reports from it.
	closed map[string]closedWorkflow
	// dropped holds the request IDs of closed workflows whose completion
	// callback will never be delivered.
	dropped map[string]struct{}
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

// takeAttachFault pops the next callback-attach fault. The caller holds mu.
func (f *faultState) takeAttachFault() error {
	if len(f.attachQueue) == 0 {
		return nil
	}
	next := f.attachQueue[0]
	f.attachQueue = f.attachQueue[1:]
	return next
}

type describeOutcome struct {
	status    enumspb.WorkflowExecutionStatus
	closeTime time.Time
	err       error
}

// closedWorkflow is how and when a workflow the scheduler started ended.
type closedWorkflow struct {
	status enumspb.WorkflowExecutionStatus
	at     time.Time
}

// runIDPrefix prefixes the request ID in the run ID of every workflow the start
// stub starts.
const runIDPrefix = "run-"

// takeDescribeOutcome answers a describe of runID at the given time. A queued
// outcome wins. Otherwise a workflow this scheduler started reports its true
// state, and any other (one V1 started) reports that it completed just now.
func (f *faultState) takeDescribeOutcome(runID string, now time.Time) describeOutcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.describeCalls++
	if len(f.describeQueue) > 0 {
		next := f.describeQueue[0]
		f.describeQueue = f.describeQueue[1:]
		next.closeTime = now
		return next
	}
	if closed, ok := f.closed[runID]; ok {
		return describeOutcome{status: closed.status, closeTime: closed.at}
	}
	requestID, ok := strings.CutPrefix(runID, runIDPrefix)
	if _, started := f.serverStarted[requestID]; !ok || !started {
		return describeOutcome{status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, closeTime: now}
	}
	return describeOutcome{status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}
}

// closeWorkflow records that the workflow behind requestID ended, keeping its
// first outcome if it is closed more than once.
func (d *Driver) closeWorkflow(requestID string, outcome completionOutcome) {
	// A start the scheduler has not recorded yet has the run ID the start stub gave it.
	runID := runIDPrefix + requestID
	d.ReadScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) {
		if s.IsSentinel() {
			return
		}
		for _, start := range s.Invoker.Get(ctx).GetBufferedStarts() {
			if start.GetRequestId() == requestID && start.GetRunId() != "" {
				runID = start.GetRunId()
			}
		}
	})
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	if _, ok := d.faults.closed[runID]; !ok {
		d.faults.closed[runID] = closedWorkflow{status: outcome.status(), at: d.Now()}
	}
}

// startLegacyWorkflow is the history StartWorkflowExecution stub behind a V2->V1 migration.
func (f *faultState) startLegacyWorkflow(req *historyservice.StartWorkflowExecutionRequest) (*historyservice.StartWorkflowExecutionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.legacyQueue) > 0 {
		err := f.legacyQueue[0]
		f.legacyQueue = f.legacyQueue[1:]
		if err != nil {
			return nil, err
		}
	}
	if len(f.legacyStarts) > 0 {
		// WorkflowIdConflictPolicy FAIL: the V1 workflow is already running.
		return nil, serviceerror.NewWorkflowExecutionAlreadyStarted("V1 scheduler workflow already running", "", "legacy-run")
	}
	f.legacyStarts = append(f.legacyStarts, req)
	return &historyservice.StartWorkflowExecutionResponse{RunId: "legacy-run"}, nil
}

// DescribeOutcome is what DescribeWorkflowExecution reports for a workflow V1 started.
type DescribeOutcome int

const (
	// DescribeRunning reports the workflow still running, so a callback gets attached.
	DescribeRunning DescribeOutcome = iota + 1
	// DescribeCompleted, DescribeFailed and DescribeNotFound report it gone.
	DescribeCompleted
	DescribeFailed
	DescribeNotFound
	// DescribeUnavailable fails the RPC with a transient error.
	DescribeUnavailable
)

// DescribeOutcomes lists every DescribeOutcome, for tests that draw one at random.
var DescribeOutcomes = []DescribeOutcome{
	DescribeRunning, DescribeCompleted, DescribeFailed, DescribeNotFound, DescribeUnavailable,
}

// InjectDescribeOutcome sets what the next DescribeWorkflowExecution RPC with
// no outcome queued for it reports.
func (d *Driver) InjectDescribeOutcome(outcome DescribeOutcome) {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	var next describeOutcome
	switch outcome {
	case DescribeRunning:
		next.status = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	case DescribeFailed:
		next.status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	case DescribeNotFound:
		next.err = serviceerror.NewNotFound("injected: workflow not found")
	case DescribeUnavailable:
		next.err = serviceerror.NewUnavailable("injected: unavailable")
	default:
		next.status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	}
	d.faults.describeQueue = append(d.faults.describeQueue, next)
}

// InjectAttachFault makes the next callback-attach RPC fail with a transient error.
func (d *Driver) InjectAttachFault() {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	d.faults.attachQueue = append(d.faults.attachQueue, serviceerror.NewUnavailable("injected: unavailable"))
}

// InjectLegacyStartFault makes the next start of the V1 scheduler workflow,
// issued by a V2->V1 migration, fail with a transient error.
func (d *Driver) InjectLegacyStartFault() {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	d.faults.legacyQueue = append(d.faults.legacyQueue, serviceerror.NewUnavailable("injected: unavailable"))
}

// MigrationExports returns the StartScheduleArgs of every V1 scheduler workflow
// a V2->V1 migration started, decoded from the start request's input.
func (d *Driver) MigrationExports() []*schedulespb.StartScheduleArgs {
	d.T.Helper()
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	out := make([]*schedulespb.StartScheduleArgs, 0, len(d.faults.legacyStarts))
	for _, req := range d.faults.legacyStarts {
		args := &schedulespb.StartScheduleArgs{}
		if err := sdk.PreferProtoDataConverter.FromPayloads(req.GetStartRequest().GetInput(), args); err != nil {
			d.T.Fatalf("decoding migrated StartScheduleArgs failed: %v", err)
		}
		out = append(out, args)
	}
	return out
}

// canCallBack reports whether the workflow behind requestID can deliver a
// completion callback: this scheduler started it, or attached a callback to it,
// and its completion was not dropped.
func (d *Driver) canCallBack(requestID string) bool {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	if _, dropped := d.faults.dropped[requestID]; dropped {
		return false
	}
	_, started := d.faults.serverStarted[requestID]
	_, attached := d.faults.attached[requestID]
	return started || attached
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
	d.faults.attachQueue = nil
	d.faults.describeQueue = nil
	d.faults.legacyQueue = nil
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

func (o completionOutcome) status() enumspb.WorkflowExecutionStatus {
	switch o {
	case failedOutcome:
		return enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	case canceledOutcome:
		return enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED
	case terminatedOutcome:
		return enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	case timedOutOutcome:
		return enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
	default:
		return enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	}
}

// DropCompletion closes the oldest running workflow without delivering its
// completion callback, and never will: the scheduler can only learn that it
// ended by describing it. It returns false if no workflow is running.
func (d *Driver) DropCompletion() bool {
	d.T.Helper()
	requestID := d.oldestRunningRequestID()
	if requestID == "" {
		return false
	}
	d.closeWorkflow(requestID, successOutcome)
	d.rpcMu.Lock()
	d.faults.dropped[requestID] = struct{}{}
	d.rpcMu.Unlock()
	return true
}

// DescribeCalls returns how many DescribeWorkflowExecution RPCs the scheduler has made.
func (d *Driver) DescribeCalls() int {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	return d.faults.describeCalls
}

// completionDropped reports whether DropCompletion closed the workflow behind requestID.
func (d *Driver) completionDropped(requestID string) bool {
	d.rpcMu.Lock()
	defer d.rpcMu.Unlock()
	_, dropped := d.faults.dropped[requestID]
	return dropped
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
	_ = d.executeSideEffect(d.dispatchedOrder[pick%len(d.dispatchedOrder)])
	return true
}

// executeSideEffect runs one physical side-effect task and commits. It returns
// false if the handler returned an error, in which case the queue would retry it.
func (d *Driver) executeSideEffect(task *tasks.ChasmTask) bool {
	d.T.Helper()
	_, redispatch := d.dispatchedSideEffects[task]
	if !redispatch {
		d.dispatchedSideEffects[task] = struct{}{}
		d.dispatchedOrder = append(d.dispatchedOrder, task)
	}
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
		if _, ok := errors.AsType[*serviceerror.NotFound](execErr); ok {
			execErr = nil
		}
	}
	if execErr != nil && !redispatch {
		// Left pending: the queue retries a task whose handler failed.
		delete(d.dispatchedSideEffects, task)
		d.dispatchedOrder = d.dispatchedOrder[:len(d.dispatchedOrder)-1]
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
	return execErr == nil
}
