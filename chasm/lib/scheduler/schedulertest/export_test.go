package schedulertest

// StrictDrain makes the drain oracle stop excusing known bugs for one test.
func StrictDrain(t interface{ Cleanup(func()) }) {
	prev := tolerateKnownBugPatchSkipsJitteredAction
	tolerateKnownBugPatchSkipsJitteredAction = false
	t.Cleanup(func() { tolerateKnownBugPatchSkipsJitteredAction = prev })
}
