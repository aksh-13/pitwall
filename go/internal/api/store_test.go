package api

import (
	"fmt"
	"testing"
	"time"

	"pitwall/internal/twin"
)

// A fixed "now" so tests do not depend on the real clock.
var testNow = time.UnixMilli(1_765_000_000_000)

func newTestStore() *Store { return NewStore(func() time.Time { return testNow }) }

func twinSeen(vin string, ago time.Duration, applied uint64) twin.Twin {
	return twin.Twin{VIN: vin, LastCreatedMs: testNow.Add(-ago).UnixMilli(), Applied: applied}
}

func alertAt(vin string, ms int64) twin.Alert {
	return twin.Alert{ID: fmt.Sprintf("%s:overheat:%d", vin, ms), VIN: vin, Rule: "overheat", CreatedMs: ms, Value: 61}
}

func TestOnlineWithin30Seconds(t *testing.T) {
	s := newTestStore()
	s.PutTwin(twinSeen("A", 29*time.Second, 1))
	s.PutTwin(twinSeen("B", 31*time.Second, 1))

	a, _ := s.Vehicle("A")
	b, _ := s.Vehicle("B")
	if !a.Online {
		t.Error("a car seen 29s ago should be online")
	}
	if b.Online {
		t.Error("a car seen 31s ago should be offline")
	}
}

func TestPutTwinReplacesByVin(t *testing.T) {
	s := newTestStore()
	s.PutTwin(twinSeen("A", 5*time.Second, 1))
	s.PutTwin(twinSeen("A", 1*time.Second, 2))

	all := s.Vehicles()
	if len(all) != 1 {
		t.Fatalf("Vehicles() has %d entries, want 1", len(all))
	}
	if all[0].Applied != 2 {
		t.Errorf("kept applied=%d, want the later twin (2)", all[0].Applied)
	}
}

func TestVehiclesAreSortedByVin(t *testing.T) {
	s := newTestStore()
	for _, vin := range []string{"C", "A", "B"} {
		s.PutTwin(twinSeen(vin, time.Second, 1))
	}
	all := s.Vehicles()
	if all[0].VIN != "A" || all[1].VIN != "B" || all[2].VIN != "C" {
		t.Errorf("order = %s %s %s, want A B C (a stable order keeps the dashboard grid still)", all[0].VIN, all[1].VIN, all[2].VIN)
	}
}

func TestUnknownVehicle(t *testing.T) {
	if _, ok := newTestStore().Vehicle("nope"); ok {
		t.Error("Vehicle() found a car that was never stored")
	}
}

func TestStatsCounts(t *testing.T) {
	s := newTestStore()
	s.PutTwin(twinSeen("A", time.Second, 10))
	s.PutTwin(twinSeen("B", time.Minute, 5))
	s.AddAlert(alertAt("A", 1000))
	s.SetGroup(42, 2)

	st := s.Stats()
	if st.Cars != 2 || st.Online != 1 {
		t.Errorf("cars=%d online=%d, want 2 and 1", st.Cars, st.Online)
	}
	if st.AppliedTotal != 15 {
		t.Errorf("applied_total=%d, want 15", st.AppliedTotal)
	}
	if st.AlertsTotal != 1 {
		t.Errorf("alerts_total=%d, want 1", st.AlertsTotal)
	}
	if st.Lag != 42 || st.Processors != 2 {
		t.Errorf("lag=%d processors=%d, want 42 and 2", st.Lag, st.Processors)
	}
}

func TestEventsPerSecond(t *testing.T) {
	now := testNow
	s := NewStore(func() time.Time { return now })
	s.PutTwin(twin.Twin{VIN: "A", LastCreatedMs: now.UnixMilli(), Applied: 100})
	s.Tick()

	now = now.Add(2 * time.Second)
	s.PutTwin(twin.Twin{VIN: "A", LastCreatedMs: now.UnixMilli(), Applied: 300})
	s.Tick()

	if got := s.Stats().EventsPerSec; got != 100 {
		t.Errorf("events_per_sec = %v, want 100 (200 more events over 2 seconds)", got)
	}
}

func TestEventsPerSecondIsAveragedOverAFewSeconds(t *testing.T) {
	// Twins arrive in bursts (the processor writes once a second), so a
	// second-by-second rate would jump between 0 and double. Averaging over
	// the last few ticks gives a steady number.
	now := testNow
	s := NewStore(func() time.Time { return now })
	totals := []uint64{0, 0, 2000, 2000, 4000} // bursts of 2000 every other second
	for _, total := range totals {
		s.PutTwin(twin.Twin{VIN: "A", LastCreatedMs: now.UnixMilli(), Applied: total})
		s.Tick()
		now = now.Add(time.Second)
	}
	if got := s.Stats().EventsPerSec; got != 1000 {
		t.Errorf("events_per_sec = %v, want 1000 (4000 events over 4 seconds)", got)
	}
}

func TestDuplicateAlertIdIgnored(t *testing.T) {
	s := newTestStore()
	s.AddAlert(alertAt("A", 1000))
	s.AddAlert(alertAt("A", 1000)) // the same alert again, as after a processor crash

	if got := len(s.Alerts(10)); got != 1 {
		t.Errorf("Alerts() has %d entries, want 1", got)
	}
	if got := s.Stats().AlertsTotal; got != 1 {
		t.Errorf("alerts_total = %d, want 1", got)
	}
}

func TestAlertsNewestFirstAndCapped(t *testing.T) {
	s := newTestStore()
	for i := int64(1); i <= 600; i++ {
		s.AddAlert(alertAt("A", i))
	}
	got := s.Alerts(1000)
	if len(got) != 500 {
		t.Fatalf("Alerts(1000) has %d entries, want the newest 500", len(got))
	}
	if got[0].CreatedMs != 600 {
		t.Errorf("first alert created_ms = %d, want 600 (newest first)", got[0].CreatedMs)
	}
	if got := s.Alerts(2); len(got) != 2 || got[1].CreatedMs != 599 {
		t.Errorf("Alerts(2) = %+v, want the two newest", got)
	}
}

// The API counts any alert ID it sees twice, for as long as it runs. With the
// processor writing alerts inside transactions this must stay at zero, and
// verify fails the run if it does not.
func TestRepeatedAlertIsCountedEvenAfterItLeftTheList(t *testing.T) {
	s := newTestStore()
	s.AddAlert(alertAt("A", 1))
	for i := int64(2); i <= 600; i++ {
		s.AddAlert(alertAt("A", i)) // pushes alert 1 out of the 500 that are kept for display
	}
	if got := s.Stats().DuplicateAlerts; got != 0 {
		t.Fatalf("duplicate_alerts = %d before any repeat, want 0", got)
	}

	s.AddAlert(alertAt("A", 1))

	if got := s.Stats().DuplicateAlerts; got != 1 {
		t.Errorf("duplicate_alerts = %d, want 1", got)
	}
	if got := s.Stats().AlertsTotal; got != 600 {
		t.Errorf("alerts_total = %d, want 600 (a repeat is not a new alert)", got)
	}
}
