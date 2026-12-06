package schedulertest

import (
	"fmt"
	"slices"
)

// Violation describes a single broken invariant.
type Violation struct {
	Name    string
	Message string
}

func (v Violation) String() string {
	return fmt.Sprintf("[%s] %s", v.Name, v.Message)
}

// CheckInvariants evaluates the scheduler invariants against a settled state
// (cur). When prev is non-nil it also checks cross-step invariants (monotonicity,
// closed-is-terminal). It returns all violations found; an empty slice means the
// state is healthy.
//
// The invariants encode the legitimate-quiescence rules from Scheduler.isHeldOpen
// and Scheduler.getIdleExpiration: a non-closed schedule may have no pending task
// only when it is held open (paused or draining a backfill). Any other taskless,
// non-closed state is the "stuck" bug class.
func CheckInvariants(prev *Snapshot, cur Snapshot) []Violation {
	var violations []Violation
	add := func(name, format string, args ...any) {
		violations = append(violations, Violation{Name: name, Message: fmt.Sprintf(format, args...)})
	}

	// (1) No-stuck (primary): a live schedule must always have a way to make
	// progress. The only taskless, non-closed state allowed is "held open"
	// (paused or pending backfill). When idle is armed there is a pending idle
	// task, so HasPendingTask covers that case.
	if !cur.Closed && !cur.HasPendingTask && !cur.IsHeldOpen {
		add("no-stuck",
			"scheduler has no pending task, is not closed, and is not held open "+
				"(paused=%v backfillers=%d) at now=%s — stuck",
			cur.Paused, cur.BackfillerCount, cur.Now.Format("2006-01-02T15:04:05"))
	}

	// (2) Idle correctness: a held-open schedule must never have an idle-close
	// armed; idle close would race the customer's intent to resume/drain.
	// A migration to V1 pauses the schedule itself and leaves any armed idle
	// close in place until it closes the schedule, still paused.
	if cur.IsHeldOpen && !cur.IdleCloseTime.IsZero() && !cur.Migrating && !cur.Closed {
		add("idle-not-while-held-open",
			"scheduler is held open (paused=%v backfillers=%d) but has idle close armed at %s",
			cur.Paused, cur.BackfillerCount, cur.IdleCloseTime.Format("2006-01-02T15:04:05"))
	}

	// (2a) Buffer bound: the total buffered starts must never exceed MaxBufferSize.
	// The generator sizes each fill against this cap (remaining = MaxBufferSize -
	// len(buffered)); exceeding it means the limit was not enforced and CHASM state
	// can grow without bound (oversized state, persistence failures, OOM).
	if cur.MaxBufferSize > 0 && cur.BufferedStartsCount > cur.MaxBufferSize {
		add("buffer-bound",
			"buffered starts = %d, exceeding MaxBufferSize=%d",
			cur.BufferedStartsCount, cur.MaxBufferSize)
	}

	// (2b) Action budget: a single InvokerExecuteTask must not take more actions
	// (start + terminate + cancel RPCs) than MaxActionsPerExecution. Exceeding it
	// means the per-execution rate protection was bypassed — e.g. the action budget
	// reset across the terminate/cancel/start phases, letting one execution take up
	// to a multiple of the configured maximum.
	if cur.MaxActionsPerExecution > 0 && cur.MaxActionsObserved > cur.MaxActionsPerExecution {
		add("action-budget",
			"a single ExecuteTask took %d actions, exceeding MaxActionsPerExecution=%d",
			cur.MaxActionsObserved, cur.MaxActionsPerExecution)
	}

	violations = append(violations, checkLedger(prev, cur)...)

	// (2c) A V2->V1 migration starts exactly one V1 scheduler workflow.
	if cur.MigrationExports > 1 {
		add("migration-double-export", "%d V1 scheduler workflows were started for one schedule", cur.MigrationExports)
	}

	if prev != nil {
		// (2d) Frozen while migrating: once the schedule has begun handing off to
		// V1 it must start nothing itself, or V1 starts the same action again
		// from the buffer it is handed.
		if prev.Migrating && cur.ServerStarted > prev.ServerStarted {
			add("migration-not-frozen",
				"%d workflow(s) were started after the migration to V1 began",
				cur.ServerStarted-prev.ServerStarted)
		}

		// (3) Closed is terminal: a closed schedule must never reopen.
		if prev.Closed && !cur.Closed {
			add("closed-terminal", "scheduler reopened after being closed")
		}

		// (4) High-water-mark monotonicity: generator/invoker HWMs never regress.
		if cur.GeneratorLPT.Before(prev.GeneratorLPT) {
			add("hwm-monotonic-generator",
				"generator high-water mark went backward: %s -> %s",
				prev.GeneratorLPT.Format("2006-01-02T15:04:05"),
				cur.GeneratorLPT.Format("2006-01-02T15:04:05"))
		}
		if cur.InvokerLPT.Before(prev.InvokerLPT) {
			add("hwm-monotonic-invoker",
				"invoker high-water mark went backward: %s -> %s",
				prev.InvokerLPT.Format("2006-01-02T15:04:05"),
				cur.InvokerLPT.Format("2006-01-02T15:04:05"))
		}
	}

	return violations
}

// fataler is the subset of testing.TB the invariant assertion helper needs.
type fataler interface {
	Helper()
	Fatalf(format string, args ...any)
}

// CheckInvariantsHook returns an AfterStep hook that captures a snapshot after
// every step and fails the test on the first invariant violation. It threads the
// previous snapshot so cross-step invariants are checked. This is the normal way
// invariant checking is wired into a Driver:
//
//	d := NewDriver(t)
//	d.AfterStep = CheckInvariantsHook(t)
func CheckInvariantsHook(t fataler) func(d *Driver) {
	var prev *Snapshot
	return func(d *Driver) {
		t.Helper()
		cur := d.Snapshot()
		if violations := CheckInvariants(prev, cur); len(violations) > 0 {
			t.Fatalf("scheduler invariant violation at step (now=%s): %s",
				cur.Now.Format("2006-01-02T15:04:05"), violations[0])
		}
		snap := cur
		prev = &snap
	}
}

// checkLedger checks that every start the scheduler buffered is either sent to
// StartWorkflowExecution or discarded on purpose, and never lost to a close.
func checkLedger(prev *Snapshot, cur Snapshot) []Violation {
	var violations []Violation
	add := func(name, format string, args ...any) {
		violations = append(violations, Violation{Name: name, Message: fmt.Sprintf(format, args...)})
	}

	if cur.Migrating || cur.MigrationExports > 0 {
		// A migration hands the buffer to the V1 workflow, then closes the schedule.
		return nil
	}

	// Terminal half: a schedule never closes while a start it buffered is
	// still waiting for InvokerExecuteTask (temporal#13016).
	//
	// The idle deadline does not wait for a running workflow, in V1 or V2: a
	// schedule with no action left closes IdleTime after its last event even if
	// starts are still buffered behind a workflow that outlives it. A dropped
	// callback is the one way these tests keep a workflow running that long
	// (IdleTime here is shorter than the first completion check), so a schedule
	// that closes while still waiting on one is excused.
	if lost := cur.unsentStarts(); cur.Closed && len(lost) > 0 && cur.LostCompletions == 0 {
		add("ledger-lost-start",
			"scheduler closed with %d buffered start(s) never sent to StartWorkflowExecution: %v",
			len(lost), lost)
	}
	if prev == nil {
		return violations
	}

	// Conservation half: every start that leaves the buffer without a RunId was
	// either sent to StartWorkflowExecution or discarded on purpose (overlap
	// skip, missed catchup, paused/limited drop). Starts that are buffered and
	// discarded within one transaction never appear pending, so the discard
	// counters can only exceed the disappearances, never trail.
	var silent []string
	for id := range prev.PendingStarts {
		_, still := cur.PendingStarts[id]
		_, sent := cur.StartRequested[id]
		if !still && !sent {
			silent = append(silent, id)
		}
	}
	discarded := (cur.OverlapSkipped - prev.OverlapSkipped) + (cur.DroppedStarts - prev.DroppedStarts)
	// CANCEL_OTHER and TERMINATE_OTHER replace an unsent start with a newer one
	// and count it nowhere (legacyscheduler.ProcessBuffer, shared with V1), so
	// conservation cannot be checked under them.
	if int64(len(silent)) > discarded && !cur.ReplacesPendingStarts && !prev.ReplacesPendingStarts {
		slices.Sort(silent)
		add("ledger-silent-drop",
			"%d buffered start(s) left the buffer without a start RPC, but only %d discard(s) were recorded: %v",
			len(silent), discarded, silent)
	}
	return violations
}

// tolerateKnownBugUnrecordedCompletion excuses a known bug so the property test
// can keep looking for others. When a start RPC's response is lost the start
// stays buffered for a retry; if the workflow then completes before the retry
// and the retry fails transiently, no further retry is armed for it. The action
// is recorded only when something else wakes the invoker, and never if the
// schedule idle-closes first, leaving ActionCount, RemainingActions and
// RecentActions short by one action that did run.
//
// TestFaults_StartRecordedAfterLostResponseAndEarlyCompletion is the regression
// test; delete this once it passes.
var tolerateKnownBugUnrecordedCompletion = true

// unsentStarts returns the pending starts the schedule still owes a start RPC, sorted.
func (snap Snapshot) unsentStarts() []string {
	var out []string
	for id := range snap.PendingStarts {
		if _, unrecorded := snap.UnrecordedCompletions[id]; unrecorded && tolerateKnownBugUnrecordedCompletion {
			continue
		}
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}
