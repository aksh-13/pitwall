// Package twin holds the Go versions of the two JSON records the Rust
// processor writes to Kafka. The field names here must match the Rust structs
// in processor/src/twin.rs exactly, because JSON is the only thing the two
// languages share.
package twin

// Twin is the latest known state of one car.
// Pointer fields are nil when the car has never reported that value.
type Twin struct {
	VIN              string   `json:"vin"`
	Partition        int32    `json:"partition"`
	LastCreatedMs    int64    `json:"last_created_ms"`
	Applied          uint64   `json:"applied"`
	AppliedSum       uint64   `json:"applied_sum"` // fingerprint of exactly which events were applied
	Soc              *float64 `json:"soc"`
	Lat              *float64 `json:"lat"`
	Lon              *float64 `json:"lon"`
	Speed            *float64 `json:"speed"`
	TempMax          *float64 `json:"temp_max"`
	Odometer         *float64 `json:"odometer"`
	ChargeState      *string  `json:"charge_state"`
	OverheatStreak   uint32   `json:"overheat_streak"`
	OverheatActive   bool     `json:"overheat_active"`
	LowBatteryActive bool     `json:"low_battery_active"`
	UpdatedBy        string   `json:"updated_by"`
}

// Alert is one "overheat" or "low_battery" event.
type Alert struct {
	ID        string  `json:"id"`
	VIN       string  `json:"vin"`
	Rule      string  `json:"rule"`
	CreatedMs int64   `json:"created_ms"`
	Value     float64 `json:"value"`
}
