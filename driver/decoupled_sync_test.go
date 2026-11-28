package driver_test

import (
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/schedule"
)

// Sync runs beside decoupled consensus: every member's message reaches its subnet, every
// contribution reaches every node, and the finality chain is unchanged.
func TestDecoupledSyncFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := dcYAML + "sync: {size: 6, subnets: 2, target_aggregators: 2}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		if len(a.SyncSubscribers) != 2 {
			t.Fatalf("sync subscribers %v, want 2 subnets", a.SyncSubscribers)
		}
		for slot := range a.Params.NumSlots {
			assertSyncCoverageNoLeakage(t, a, clock.Recorder, slot)
			assertSyncContributionCoverage(t, a, clock.Recorder, slot)
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
		}
	})
}
