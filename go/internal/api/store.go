// Package api serves the fleet's live state over HTTP and hosts the dashboard.
//
// It owns no data. Everything it knows comes from two Kafka topics the
// processor writes: the twins topic (latest state per car) and the alerts
// topic. On every start it reads both from the beginning, so restarting the
// API loses nothing.
package api

import (
	"sort"
	"sync"
	"time"

	"pitwall/internal/twin"
)

const (
	// A car is "online" if it has been heard from within this long.
	onlineWindow = 30 * time.Second
	// How many alerts are kept for the dashboard.
	maxAlerts = 500
)

// Vehicle is a twin plus whether the car is online right now.
//
// "Offline" is worked out here, not by the processor, because it depends on
// the current time. The processor replays old messages after a crash, and a
// clock-based rule there would misfire.
type Vehicle struct {
	twin.Twin
	Online bool `json:"online"`
}

// Stats is the fleet summary shown at the top of the dashboard.
type Stats struct {
	Namespace    string  `json:"namespace"`
	Cars         int     `json:"cars"`
	Online       int     `json:"online"`
	AppliedTotal uint64  `json:"applied_total"`
	EventsPerSec float64 `json:"events_per_sec"`
	// Lag is how many telemetry messages are in Kafka that the processors
	// have not yet committed. It grows when a processor is down.
	Lag         int64 `json:"lag"`
	Processors  int   `json:"processors"`
	AlertsTotal int   `json:"alerts_total"`
	// DuplicateAlerts counts alert IDs seen more than once since the API
	// started. The processor commits each alert exactly once, so this should
	// stay at zero. Verify fails a run if it does not.
	DuplicateAlerts int `json:"duplicate_alerts"`
}

// Store is the API's in-memory copy of the twins and recent alerts.
type Store struct {
	now func() time.Time

	mu              sync.RWMutex
	twins           map[string]twin.Twin
	alerts          []twin.Alert        // oldest first, at most maxAlerts
	alertIDs        map[string]struct{} // every alert ID seen since the API started
	alertsTotal     int
	duplicateAlerts int
	lag             int64
	processors      int

	// For events per second: the fleet's applied total at the last few Ticks.
	samples      []sample
	eventsPerSec float64
}

// sample is the fleet's applied total at one moment.
type sample struct {
	at      time.Time
	applied uint64
}

// rateWindow is how many seconds events-per-second is averaged over.
const rateWindow = 5

func NewStore(now func() time.Time) *Store {
	return &Store{now: now, twins: map[string]twin.Twin{}, alertIDs: map[string]struct{}{}}
}

// PutTwin stores the newest version of a car's twin.
func (s *Store) PutTwin(t twin.Twin) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.twins[t.VIN] = t
}

// AddAlert records an alert. The processor commits each alert exactly once,
// inside a transaction, and the API only reads committed records, so a
// repeated ID should never arrive. If one does it is counted, not shown, and
// verify treats any count above zero as a failure.
func (s *Store) AddAlert(a twin.Alert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, seen := s.alertIDs[a.ID]; seen {
		s.duplicateAlerts++
		return
	}
	s.alertIDs[a.ID] = struct{}{}
	s.alerts = append(s.alerts, a)
	s.alertsTotal++
	if len(s.alerts) > maxAlerts {
		s.alerts = s.alerts[1:]
	}
}

// SetGroup records what Kafka says about the processors' consumer group.
func (s *Store) SetGroup(lag int64, processors int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lag, s.processors = lag, processors
}

// Tick is called about once a second. It works out events per second from how
// much the fleet's applied total grew over the last few calls.
func (s *Store) Tick() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples = append(s.samples, sample{at: s.now(), applied: s.appliedTotalLocked()})
	if len(s.samples) > rateWindow+1 {
		s.samples = s.samples[1:]
	}
	// Twins arrive in once-a-second bursts, so compare the newest sample with
	// the oldest one kept, not just the previous one.
	first, last := s.samples[0], s.samples[len(s.samples)-1]
	if secs := last.at.Sub(first.at).Seconds(); secs > 0 && last.applied >= first.applied {
		s.eventsPerSec = float64(last.applied-first.applied) / secs
	}
}

func (s *Store) appliedTotalLocked() uint64 {
	var total uint64
	for _, t := range s.twins {
		total += t.Applied
	}
	return total
}

func (s *Store) vehicleLocked(t twin.Twin) Vehicle {
	seen := time.UnixMilli(t.LastCreatedMs)
	return Vehicle{Twin: t, Online: s.now().Sub(seen) < onlineWindow}
}

// Vehicles returns every car, sorted by VIN so the order never changes.
func (s *Store) Vehicles() []Vehicle {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Vehicle, 0, len(s.twins))
	for _, t := range s.twins {
		out = append(out, s.vehicleLocked(t))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].VIN < out[j].VIN })
	return out
}

// Vehicle returns one car by VIN.
func (s *Store) Vehicle(vin string) (Vehicle, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.twins[vin]
	if !ok {
		return Vehicle{}, false
	}
	return s.vehicleLocked(t), true
}

// Alerts returns up to limit alerts, newest first.
func (s *Store) Alerts(limit int) []twin.Alert {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]twin.Alert, 0, min(limit, len(s.alerts)))
	for i := len(s.alerts) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, s.alerts[i])
	}
	return out
}

// Stats returns the fleet summary. The namespace is filled in by the handler.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{
		Cars:            len(s.twins),
		AppliedTotal:    s.appliedTotalLocked(),
		EventsPerSec:    s.eventsPerSec,
		Lag:             s.lag,
		Processors:      s.processors,
		AlertsTotal:     s.alertsTotal,
		DuplicateAlerts: s.duplicateAlerts,
	}
	for _, t := range s.twins {
		if s.vehicleLocked(t).Online {
			st.Online++
		}
	}
	return st
}
