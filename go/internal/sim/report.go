package sim

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// CarReport is one car's result for a run.
type CarReport struct {
	Acked   int `json:"acked"`   // messages a gateway confirmed
	Unacked int `json:"unacked"` // messages still unconfirmed when the run ended
	// AckedSum is a fingerprint of exactly which messages were confirmed.
	AckedSum uint64 `json:"acked_sum"`
}

// Report is what the simulator writes at the end of a run. The verify command
// compares it with what the processor says it applied.
type Report struct {
	TotalAcked   int                  `json:"total_acked"`
	TotalUnacked int                  `json:"total_unacked"`
	Cars         map[string]CarReport `json:"cars"` // keyed by VIN
}

// BuildReport summarises every car's outbox.
func BuildReport(boxes map[string]*Outbox) Report {
	r := Report{Cars: make(map[string]CarReport, len(boxes))}
	for vin, box := range boxes {
		c := CarReport{Acked: box.Acked(), Unacked: box.Len(), AckedSum: box.AckedSum()}
		r.Cars[vin] = c
		r.TotalAcked += c.Acked
		r.TotalUnacked += c.Unacked
	}
	return r
}

// WriteReport saves the report as JSON, creating the folder if needed.
func WriteReport(path string, r Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
