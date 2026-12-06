package schedulertest

// StrictDrain makes the drain oracle stop excusing known bugs for one test.
func StrictDrain(t interface{ Cleanup(func()) }) {
	prevPatch, prevUnrecorded := tolerateKnownBugPatchSkipsJitteredAction, tolerateKnownBugUnrecordedCompletion
	tolerateKnownBugPatchSkipsJitteredAction = false
	tolerateKnownBugUnrecordedCompletion = false
	t.Cleanup(func() {
		tolerateKnownBugPatchSkipsJitteredAction = prevPatch
		tolerateKnownBugUnrecordedCompletion = prevUnrecorded
	})
}
