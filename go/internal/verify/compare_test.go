package verify

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"pitwall/internal/api"
	"pitwall/internal/sim"
	"pitwall/internal/twin"
	"pitwall/internal/wire"
)

func report(cars map[string]int) sim.Report {
	r := sim.Report{Cars: map[string]sim.CarReport{}}
	for vin, acked := range cars {
		r.Cars[vin] = sim.CarReport{Acked: acked}
		r.TotalAcked += acked
	}
	return r
}

func vehicles(cars map[string]uint64) []api.Vehicle {
	var out []api.Vehicle
	for vin, applied := range cars {
		out = append(out, api.Vehicle{Twin: twin.Twin{VIN: vin, Applied: applied}})
	}
	return out
}

func TestAllEqualIsOK(t *testing.T) {
	res := Compare(report(map[string]int{"A": 10, "B": 7}), vehicles(map[string]uint64{"A": 10, "B": 7}))
	if !res.OK {
		t.Fatalf("OK = false for matching counts: %+v", res)
	}
	if res.Cars != 2 || res.Acked != 17 || res.Applied != 17 {
		t.Errorf("totals = cars %d acked %d applied %d, want 2, 17, 17", res.Cars, res.Acked, res.Applied)
	}
}

func TestLostReported(t *testing.T) {
	res := Compare(report(map[string]int{"A": 10}), vehicles(map[string]uint64{"A": 8}))
	if res.OK {
		t.Fatal("OK = true although two events were lost")
	}
	if want := []Diff{{VIN: "A", Acked: 10, Applied: 8}}; !reflect.DeepEqual(res.Lost, want) {
		t.Errorf("Lost = %+v, want %+v", res.Lost, want)
	}
	if len(res.Extra) != 0 {
		t.Errorf("Extra = %+v, want none", res.Extra)
	}
}

func TestDoubleCountReported(t *testing.T) {
	res := Compare(report(map[string]int{"A": 10}), vehicles(map[string]uint64{"A": 11}))
	if res.OK {
		t.Fatal("OK = true although an event was counted twice")
	}
	if want := []Diff{{VIN: "A", Acked: 10, Applied: 11}}; !reflect.DeepEqual(res.Extra, want) {
		t.Errorf("Extra = %+v, want %+v", res.Extra, want)
	}
}

func TestCarOnlyInAPIFails(t *testing.T) {
	// Leftovers from an earlier run must not pass silently.
	res := Compare(report(map[string]int{"A": 10}), vehicles(map[string]uint64{"A": 10, "Z": 5}))
	if res.OK {
		t.Fatal("OK = true although the API has a car the report does not")
	}
	if !reflect.DeepEqual(res.UnknownToReport, []string{"Z"}) {
		t.Errorf("UnknownToReport = %v, want [Z]", res.UnknownToReport)
	}
}

func TestCarOnlyInReportFails(t *testing.T) {
	res := Compare(report(map[string]int{"A": 10, "B": 4}), vehicles(map[string]uint64{"A": 10}))
	if res.OK {
		t.Fatal("OK = true although a car's events never reached the API")
	}
	if !reflect.DeepEqual(res.MissingFromAPI, []string{"B"}) {
		t.Errorf("MissingFromAPI = %v, want [B]", res.MissingFromAPI)
	}
}

func TestCarThatSentNothingIsNotMissing(t *testing.T) {
	// A car with zero acknowledged messages has nothing to be applied.
	res := Compare(report(map[string]int{"A": 10, "B": 0}), vehicles(map[string]uint64{"A": 10}))
	if !res.OK {
		t.Fatalf("OK = false for a car that never sent anything: %+v", res)
	}
}

func TestUnackedFails(t *testing.T) {
	r := report(map[string]int{"A": 10})
	r.TotalUnacked = 3
	res := Compare(r, vehicles(map[string]uint64{"A": 10}))
	if res.OK {
		t.Fatal("OK = true although 3 messages were never acknowledged")
	}
	if res.Unacked != 3 {
		t.Errorf("Unacked = %d, want 3", res.Unacked)
	}
}

func TestResultsAreSortedByVin(t *testing.T) {
	res := Compare(report(map[string]int{"C": 5, "A": 5, "B": 5}), vehicles(map[string]uint64{"C": 1, "A": 1, "B": 1}))
	if len(res.Lost) != 3 || res.Lost[0].VIN != "A" || res.Lost[1].VIN != "B" || res.Lost[2].VIN != "C" {
		t.Errorf("Lost = %+v, want sorted by VIN", res.Lost)
	}
}

func TestMissingReportFileMessage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nope", "report.json")
	_, err := LoadReport(path)
	if err == nil {
		t.Fatal("LoadReport of a missing file returned no error")
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("error %q does not name the file", err)
	}
}

func TestSummaryLine(t *testing.T) {
	ok := Compare(report(map[string]int{"A": 10}), vehicles(map[string]uint64{"A": 10}))
	if got := ok.Summary(); !strings.Contains(got, "PASS") || !strings.Contains(got, "lost 0") || !strings.Contains(got, "double-counted 0") {
		t.Errorf("passing summary = %q", got)
	}
	bad := Compare(report(map[string]int{"A": 10}), vehicles(map[string]uint64{"A": 8}))
	if got := bad.Summary(); !strings.Contains(got, "FAIL") || !strings.Contains(got, "lost 2") {
		t.Errorf("failing summary = %q", got)
	}
}

// Same count, different messages: one lost and another applied twice. A count
// check cannot see this. The fingerprint check must.
func TestSameCountButDifferentMessagesFails(t *testing.T) {
	r := sim.Report{TotalAcked: 2, Cars: map[string]sim.CarReport{
		"A": {Acked: 2, AckedSum: wire.MixID(1000) + wire.MixID(2000)},
	}}
	// The processor applied message 2000 twice and never applied 1000.
	v := []api.Vehicle{{Twin: twin.Twin{VIN: "A", Applied: 2, AppliedSum: wire.MixID(2000) + wire.MixID(2000)}}}

	res := Compare(r, v)
	if res.OK {
		t.Fatal("OK = true although the applied messages are not the acknowledged ones")
	}
	if !reflect.DeepEqual(res.WrongSet, []string{"A"}) {
		t.Errorf("WrongSet = %v, want [A]", res.WrongSet)
	}
	if !strings.Contains(res.Summary(), "wrong-set 1") {
		t.Errorf("summary %q does not report the wrong set", res.Summary())
	}
}

func TestMatchingFingerprintPasses(t *testing.T) {
	sum := wire.MixID(1000) + wire.MixID(2000)
	r := sim.Report{TotalAcked: 2, Cars: map[string]sim.CarReport{"A": {Acked: 2, AckedSum: sum}}}
	v := []api.Vehicle{{Twin: twin.Twin{VIN: "A", Applied: 2, AppliedSum: sum}}}
	if res := Compare(r, v); !res.OK || len(res.WrongSet) != 0 {
		t.Fatalf("matching fingerprints did not pass: %+v", res)
	}
}

func TestDuplicateAlertsFailTheRun(t *testing.T) {
	clean := Compare(report(map[string]int{"A": 10}), vehicles(map[string]uint64{"A": 10}))
	if res := clean.WithDuplicateAlerts(0); !res.OK {
		t.Fatalf("zero duplicate alerts turned a pass into a fail: %+v", res)
	}
	res := clean.WithDuplicateAlerts(2)
	if res.OK {
		t.Fatal("OK = true although two alerts were committed twice")
	}
	if !strings.Contains(res.Summary(), "duplicate-alerts 2") {
		t.Errorf("summary %q does not report the duplicate alerts", res.Summary())
	}
}

// A run in which nothing was acknowledged proves nothing, so it must not pass.
func TestNothingAcknowledgedFails(t *testing.T) {
	res := Compare(sim.Report{Cars: map[string]sim.CarReport{}}, nil)
	if res.OK {
		t.Fatal("OK = true for a run with no acknowledged messages")
	}
	found := false
	for _, line := range res.Details(20) {
		if strings.Contains(line, "nothing was acknowledged") {
			found = true
		}
	}
	if !found {
		t.Errorf("details do not explain the failure: %v", res.Details(20))
	}
}
