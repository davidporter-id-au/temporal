package schedulertest_test

import (
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"go.temporal.io/server/common/dynamicconfig"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/types/known/timestamppb"
	"pgregory.net/rapid"
)

// migrationCompleteSteps bounds how long a V2->V1 migration may take to close the V2 schedule.
const migrationCompleteSteps = 100

// A schedule driven through an arbitrary history is migrated to V1, and the
// state V1 would start from is migrated straight back. Nothing the schedule
// owed may be lost or started twice on the way, and what comes back must run.
func TestMigrationProperties_V2ToV1ToV2(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		start := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		idle := rapid.SampledFrom([]time.Duration{10 * time.Minute, time.Hour, 2 * time.Hour}).Draw(rt, "idleTime")
		sched := drawSchedule(rt, start, idle)
		options := func(now time.Time) []schedulertest.DriverOption {
			return []schedulertest.DriverOption{
				schedulertest.WithStartTime(now),
				schedulertest.WithConfig(configWith(func(tw *scheduler.Tweakables) { tw.IdleTime = idle })),
				schedulertest.WithMaxSideEffectLag(idle / 2),
				schedulertest.WithMaxRunDuration(idle / 2),
			}
		}

		v2 := schedulertest.NewDriver(t, append(options(start), schedulertest.WithSchedule(sched))...)
		v2.AfterStep = schedulertest.CheckInvariantsHook(rt)
		v2.AfterStep(v2)
		for range rapid.IntRange(0, 40).Draw(rt, "opsBeforeMigration") {
			applyRandomOp(rt, v2)
		}

		before := v2.Snapshot()
		if err := v2.MigrateToWorkflow(); err != nil {
			// Closed schedules have nothing to migrate.
			if !before.Closed {
				rt.Fatalf("MigrateToWorkflow rejected an open schedule: %v", err)
			}
			return
		}

		// The handoff is under way: whatever arrives now must not change what V1 receives.
		for range rapid.IntRange(0, 2).Draw(rt, "legacyStartFaults") {
			v2.InjectLegacyStartFault()
		}
		for range rapid.IntRange(0, 10).Draw(rt, "opsDuringMigration") {
			applyRandomOp(rt, v2)
		}
		for range migrationCompleteSteps {
			if v2.Snapshot().Closed {
				break
			}
			if !v2.Step() {
				break
			}
		}
		after := v2.Snapshot()
		if !after.Closed {
			rt.Fatalf("migration to V1 never completed: the V2 schedule is still open at %s", after.Now)
		}

		exports := v2.MigrationExports()
		if len(exports) != 1 {
			rt.Fatalf("migration started %d V1 scheduler workflows, want 1", len(exports))
		}
		args := exports[0]
		checkExport(rt, before, after, args)

		// V1 is not run here: its handling of this state is covered by the V1
		// tests. The state goes straight back through the V1->V2 transform.
		now := v2.Now()
		req := migration.LegacyToCreateFromMigrationStateRequest(args.GetSchedule(), args.GetInfo(), args.GetState(), nil, nil, now)
		back := schedulertest.NewDriverFromMigration(t, req, options(now)...)
		for range args.GetInfo().GetRunningWorkflows() {
			back.InjectDescribeOutcome(rapid.SampledFrom(schedulertest.DescribeOutcomes).Draw(rt, "describe"))
		}
		back.AfterStep = schedulertest.CheckInvariantsHook(rt)
		back.AfterStep(back)
		for range rapid.IntRange(0, 20).Draw(rt, "opsAfterMigration") {
			applyRandomOp(rt, back)
		}

		res := back.Drain(drainHorizon(sched, idle))
		for _, v := range schedulertest.CheckDrained(res) {
			rt.Fatalf("liveness violation after the V2->V1->V2 round trip: %s", v)
		}
	})
}

// A V1 schedule in an arbitrary state is migrated to V2, as the V1 workflow does
// when it wakes up. Whatever V1 was in the middle of, V2 must pick it up and run.
func TestMigrationProperties_ImportFromV1(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		created := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		idle := rapid.SampledFrom([]time.Duration{10 * time.Minute, time.Hour, 2 * time.Hour}).Draw(rt, "idleTime")
		sched := drawSchedule(rt, created, idle)
		// V1 migrates on a wakeup, some way into the schedule's life.
		now := created.Add(time.Duration(rapid.IntRange(1, 8*3600).Draw(rt, "ageSec")) * time.Second)
		info, state := drawLegacyState(rt, sched, created, now, idle)
		req := migration.LegacyToCreateFromMigrationStateRequest(sched, info, state, nil, nil, now)

		d := schedulertest.NewDriverFromMigration(t, req,
			schedulertest.WithStartTime(now),
			schedulertest.WithConfig(configWith(func(tw *scheduler.Tweakables) { tw.IdleTime = idle })),
			schedulertest.WithMaxSideEffectLag(idle/2),
			schedulertest.WithMaxRunDuration(idle/2),
		)
		for range info.GetRunningWorkflows() {
			d.InjectDescribeOutcome(rapid.SampledFrom(schedulertest.DescribeOutcomes).Draw(rt, "describe"))
		}
		if rapid.Bool().Draw(rt, "attachFault") {
			d.InjectAttachFault()
		}
		d.AfterStep = schedulertest.CheckInvariantsHook(rt)
		d.AfterStep(d)

		for range rapid.IntRange(0, 40).Draw(rt, "numOps") {
			applyRandomOp(rt, d)
		}

		res := d.Drain(drainHorizon(sched, idle))
		for _, v := range schedulertest.CheckDrained(res) {
			rt.Fatalf("liveness violation after importing V1 state: %s", v)
		}
	})
}

// drawLegacyState draws the state a V1 scheduler workflow holds when it calls
// executeMigration: it has generated actions up to now but not yet processed
// its buffer, so due actions arrive buffered and unstarted.
func drawLegacyState(
	rt *rapid.T,
	sched *schedulepb.Schedule,
	created, now time.Time,
	idle time.Duration,
) (*schedulepb.ScheduleInfo, *schedulespb.InternalState) {
	// Walk the spec as V1 did: every action whose jittered fire time has passed.
	// V1's high-water mark sits at the last of them, so an action that is past
	// its nominal time but not yet its fire time is still ahead of it.
	builder := legacyscheduler.NewSpecBuilder(
		dynamicconfig.SchedulerSpecWarnIterations.Get(dynamicconfig.NewNoopCollection()),
		dynamicconfig.SchedulerSpecMaxIterations.Get(dynamicconfig.NewNoopCollection()),
	)
	compiled, err := builder.NewCompiledSpec(sched.GetSpec())
	if err != nil {
		rt.Fatalf("spec does not compile: %v", err)
	}
	hwm := created
	var past []time.Time // nominal times, newest first
	for range 10000 {
		next, err := compiled.GetNextTime(schedulertest.NamespaceID+"-"+schedulertest.ScheduleID, hwm)
		if err != nil || next.Next.IsZero() || next.Next.After(now) {
			break
		}
		hwm = next.Next
		past = append([]time.Time{next.Nominal}, past...)
	}
	past = past[:min(6, len(past))]
	workflowID := func(nominal time.Time) string {
		return "scheduled-wf-" + nominal.UTC().Format(time.RFC3339)
	}

	info := &schedulepb.ScheduleInfo{
		CreateTime:  timestamppb.New(created),
		ActionCount: int64(rapid.IntRange(0, 50).Draw(rt, "actionCount")),
	}
	state := &schedulespb.InternalState{
		Namespace:         schedulertest.Namespace,
		NamespaceId:       schedulertest.NamespaceID,
		ScheduleId:        schedulertest.ScheduleID,
		ConflictToken:     int64(rapid.IntRange(1, 9).Draw(rt, "conflictToken")),
		LastProcessedTime: timestamppb.New(hwm),
	}

	// V1 does not track ALLOW_ALL runs, and other policies run one at a time.
	tracksRunning := sched.GetPolicies().GetOverlapPolicy() != enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	if tracksRunning && len(past) > 0 && rapid.Bool().Draw(rt, "running") {
		nominal := past[len(past)-1]
		exec := &commonpb.WorkflowExecution{WorkflowId: workflowID(nominal), RunId: "v1-run-running"}
		info.RunningWorkflows = append(info.RunningWorkflows, exec)
		if rapid.Bool().Draw(rt, "runningInRecent") {
			info.RecentActions = append(info.RecentActions, &schedulepb.ScheduleActionResult{
				ScheduleTime:        timestamppb.New(nominal),
				ActualTime:          timestamppb.New(nominal),
				StartWorkflowResult: exec,
				StartWorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			})
		}
		state.NeedRefresh = rapid.Bool().Draw(rt, "needRefresh")
		past = past[:len(past)-1]
	}

	// Actions V1 buffered and has not started: oldest first, as V1 appends them.
	// Past an idle window of lag, V1 and V2 both close with the start still
	// buffered, so only younger ones are drawn (as WithMaxSideEffectLag does).
	recent := 0
	for recent < len(past) && now.Sub(past[recent]) < idle/2 {
		recent++
	}
	buffered := rapid.IntRange(0, min(3, recent)).Draw(rt, "bufferedStarts")
	for i := buffered - 1; i >= 0; i-- {
		nominal := past[i]
		start := &schedulespb.BufferedStart{
			NominalTime: timestamppb.New(nominal),
			ActualTime:  timestamppb.New(nominal),
		}
		// Starts written since MigrationHandoffFixes carry their identity.
		if rapid.Bool().Draw(rt, "bufferedHasIdentity") {
			start.RequestId = "v1-req-" + nominal.UTC().Format(time.RFC3339)
			start.WorkflowId = workflowID(nominal)
		}
		state.BufferedStarts = append(state.BufferedStarts, start)
	}
	if rapid.Bool().Draw(rt, "bufferedTrigger") {
		state.BufferedStarts = append(state.BufferedStarts, &schedulespb.BufferedStart{
			NominalTime: timestamppb.New(now),
			ActualTime:  timestamppb.New(now),
			Manual:      true,
			OverlapPolicy: rapid.SampledFrom([]enumspb.ScheduleOverlapPolicy{
				enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED,
				enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
				enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
			}).Draw(rt, "triggerPolicy"),
		})
	}
	return info, state
}

// checkExport holds the state handed to V1 against the V2 schedule it came from.
func checkExport(rt *rapid.T, before, after schedulertest.Snapshot, args *schedulespb.StartScheduleArgs) {
	rt.Helper()

	// The migration pauses the V2 schedule; V1 must get the customer's own pause state.
	if got := args.GetSchedule().GetState().GetPaused(); got != before.Paused {
		rt.Fatalf("exported schedule paused=%v, but it was paused=%v before the migration", got, before.Paused)
	}

	// Every start V2 still owed is handed over, with its identity, exactly once.
	exported := make(map[string]int)
	for _, start := range args.GetState().GetBufferedStarts() {
		exported[start.GetRequestId()]++
	}
	for id, count := range exported {
		if count > 1 {
			rt.Fatalf("buffered start %q was exported %d times", id, count)
		}
		if _, owed := before.PendingStarts[id]; !owed {
			rt.Fatalf("exported buffered start %q was not pending in V2 before the migration", id)
		}
	}
	for id := range before.PendingStarts {
		// Its workflow already ran, possibly completing mid-migration; see
		// tolerateKnownBugUnrecordedCompletion.
		if _, unrecorded := before.UnrecordedCompletions[id]; unrecorded {
			continue
		}
		if _, unrecorded := after.UnrecordedCompletions[id]; unrecorded {
			continue
		}
		if exported[id] == 0 {
			rt.Fatalf("start %q was pending in V2 before the migration but was not exported to V1", id)
		}
	}

	if after.ServerStarted != before.ServerStarted {
		rt.Fatalf("V2 started %d workflow(s) while migrating", after.ServerStarted-before.ServerStarted)
	}
	if got := args.GetState().GetConflictToken(); got == 0 {
		rt.Fatalf("exported conflict token is zero")
	}
}
