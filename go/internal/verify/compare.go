// Package verify answers one question after a run: did every message a car
// was told is safe actually get applied, exactly once?
//
// The simulator's report says how many messages each car had acknowledged.
// The API says how many events the processor applied for each car. If the
// system lost nothing and double-counted nothing, the two numbers are equal
// for every single car.
package verify

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"

	"pitwall/internal/api"
	"pitwall/internal/sim"
)

// Diff is one car whose numbers disagree.
type Diff struct {
	VIN     string
	Acked   int // what the simulator says was acknowledged
	Applied int // what the processor says it applied
}

// Result is the outcome of comparing a report with the API.
type Result struct {
	OK bool

	Cars    int // cars in the report
	Acked   int // total acknowledged, from the report
	Applied int // total applied, from the API

	Lost            []Diff   // applied < acked: events went missing
	Extra           []Diff   // applied > acked: events were counted twice
	UnknownToReport []string // cars the API has that the simulator never ran
	MissingFromAPI  []string // cars that sent messages the API never saw
	// WrongSet lists cars whose counts match but whose fingerprints do not:
	// the right number of events, but not the right events.
	WrongSet []string
	Unacked  int // messages the gateways never acknowledged
	// DuplicateAlerts is how many alert IDs the API saw more than once.
	DuplicateAlerts int
}

// Compare checks every car. All lists in the result are sorted by VIN.
func Compare(report sim.Report, vehicles []api.Vehicle) Result {
	res := Result{Cars: len(report.Cars), Acked: report.TotalAcked, Unacked: report.TotalUnacked}

	applied := make(map[string]int, len(vehicles))
	sums := make(map[string]uint64, len(vehicles))
	for _, v := range vehicles {
		applied[v.VIN] = int(v.Applied)
		sums[v.VIN] = v.AppliedSum
		res.Applied += int(v.Applied)
		if _, known := report.Cars[v.VIN]; !known {
			res.UnknownToReport = append(res.UnknownToReport, v.VIN)
		}
	}

	for vin, car := range report.Cars {
		got, seen := applied[vin]
		switch {
		case !seen && car.Acked > 0:
			res.MissingFromAPI = append(res.MissingFromAPI, vin)
		case got < car.Acked:
			res.Lost = append(res.Lost, Diff{VIN: vin, Acked: car.Acked, Applied: got})
		case got > car.Acked:
			res.Extra = append(res.Extra, Diff{VIN: vin, Acked: car.Acked, Applied: got})
		case seen && sums[vin] != car.AckedSum:
			res.WrongSet = append(res.WrongSet, vin)
		}
	}

	sort.Slice(res.Lost, func(i, j int) bool { return res.Lost[i].VIN < res.Lost[j].VIN })
	sort.Slice(res.Extra, func(i, j int) bool { return res.Extra[i].VIN < res.Extra[j].VIN })
	sort.Strings(res.UnknownToReport)
	sort.Strings(res.MissingFromAPI)
	sort.Strings(res.WrongSet)

	res.OK = len(res.Lost) == 0 && len(res.Extra) == 0 &&
		len(res.UnknownToReport) == 0 && len(res.MissingFromAPI) == 0 && len(res.WrongSet) == 0 && res.Unacked == 0 &&
		res.Acked > 0 // a run that acknowledged nothing proves nothing
	return res
}

// WithDuplicateAlerts adds the API's count of alert IDs seen more than once.
// Any such alert fails the run: the processor is meant to commit each alert
// exactly once.
func (r Result) WithDuplicateAlerts(n int) Result {
	r.DuplicateAlerts = n
	if n > 0 {
		r.OK = false
	}
	return r
}

// Summary is the one-line verdict.
func (r Result) Summary() string {
	verdict := "PASS"
	if !r.OK {
		verdict = "FAIL"
	}
	lost, extra := 0, 0
	for _, d := range r.Lost {
		lost += d.Acked - d.Applied
	}
	for _, d := range r.Extra {
		extra += d.Applied - d.Acked
	}
	return fmt.Sprintf("%s: cars %d, acked %d, applied %d, lost %d, double-counted %d, wrong-set %d, duplicate-alerts %d",
		verdict, r.Cars, r.Acked, r.Applied, lost, extra, len(r.WrongSet), r.DuplicateAlerts)
}

// Details lists what went wrong, at most limit cars per kind of problem.
func (r Result) Details(limit int) []string {
	var out []string
	for i, d := range r.Lost {
		if i == limit {
			out = append(out, fmt.Sprintf("  ... and %d more cars with lost events", len(r.Lost)-limit))
			break
		}
		out = append(out, fmt.Sprintf("  lost: %s acked %d but applied %d", d.VIN, d.Acked, d.Applied))
	}
	for i, d := range r.Extra {
		if i == limit {
			out = append(out, fmt.Sprintf("  ... and %d more cars with double-counted events", len(r.Extra)-limit))
			break
		}
		out = append(out, fmt.Sprintf("  double-counted: %s acked %d but applied %d", d.VIN, d.Acked, d.Applied))
	}
	if n := len(r.WrongSet); n > 0 {
		out = append(out, fmt.Sprintf("  %d cars have the right number of events but not the right events (fingerprints differ), first: %s", n, r.WrongSet[0]))
	}
	if len(r.Extra) > 0 {
		out = append(out, "  hint: counts add up across runs in the same namespace; if this namespace has seen an earlier run, start one with a fresh namespace")
	}
	if n := len(r.MissingFromAPI); n > 0 {
		out = append(out, fmt.Sprintf("  %d cars sent messages the API never saw, first: %s", n, r.MissingFromAPI[0]))
	}
	if n := len(r.UnknownToReport); n > 0 {
		out = append(out, fmt.Sprintf("  %d cars are in the API but not in this report, first: %s (leftovers from another run? use a fresh namespace)", n, r.UnknownToReport[0]))
	}
	if r.Acked == 0 {
		out = append(out, "  nothing was acknowledged, so there is nothing to check; did the simulator reach a gateway?")
	}
	if r.DuplicateAlerts > 0 {
		out = append(out, fmt.Sprintf("  %d alerts were committed more than once", r.DuplicateAlerts))
	}
	if r.Unacked > 0 {
		out = append(out, fmt.Sprintf("  %d messages were never acknowledged by a gateway", r.Unacked))
	}
	return out
}

// LoadReport reads the simulator's report file.
func LoadReport(path string) (sim.Report, error) {
	var r sim.Report
	data, err := os.ReadFile(path)
	if err != nil {
		return r, fmt.Errorf("cannot read report %s: %w (run the simulator first)", path, err)
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return r, fmt.Errorf("report %s is not valid JSON: %w", path, err)
	}
	return r, nil
}
