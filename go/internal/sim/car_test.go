package sim

import (
	"testing"
	"time"

	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"

	"pitwall/internal/wire"
)

// field returns the numeric value a payload carries for one telemetry field.
func field(t *testing.T, p *protos.Payload, key protos.Field) (float64, bool) {
	t.Helper()
	for _, d := range p.GetData() {
		if d.GetKey() == key {
			return d.GetValue().GetDoubleValue(), true
		}
	}
	return 0, false
}

func TestVINFormat(t *testing.T) {
	vin := NewCar(42, 1, false).VIN()
	if vin != "SIM00000000000042" {
		t.Fatalf("VIN = %q, want SIM00000000000042", vin)
	}
	if len(vin) != 17 {
		t.Fatalf("VIN length = %d, want 17", len(vin))
	}
}

func TestCreatedAtStrictlyIncreases(t *testing.T) {
	car := NewCar(1, 1, false)
	now := time.UnixMilli(1_765_000_000_000)
	var last int64
	for i := 0; i < 5; i++ {
		// The clock never moves, yet every message must get a newer timestamp.
		ms := wire.CreatedMs(car.Step(now, time.Second))
		if ms <= last {
			t.Fatalf("step %d: created_ms %d is not greater than previous %d", i, ms, last)
		}
		last = ms
	}
}

func TestStepIsDeterministic(t *testing.T) {
	a, b := NewCar(7, 99, true), NewCar(7, 99, true)
	now := time.UnixMilli(1_765_000_000_000)
	for i := 0; i < 50; i++ {
		now = now.Add(time.Second)
		pa, pb := a.Step(now, time.Second), b.Step(now, time.Second)
		if !proto.Equal(pa, pb) {
			t.Fatalf("step %d: same index and seed produced different payloads", i)
		}
	}
}

func TestFaultyCarOverheats(t *testing.T) {
	car := NewCar(3, 1, true)
	now := time.UnixMilli(1_765_000_000_000)
	streak := 0
	for i := 0; i < 300; i++ {
		now = now.Add(time.Second)
		temp, ok := field(t, car.Step(now, time.Second), protos.Field_ModuleTempMax)
		if !ok {
			t.Fatal("payload has no ModuleTempMax")
		}
		if temp >= 60 {
			streak++
			if streak >= 3 {
				return
			}
		} else {
			streak = 0
		}
	}
	t.Fatal("faulty car never reported ModuleTempMax >= 60 three times in a row within 300 steps")
}

func TestHealthyCarDoesNotOverheat(t *testing.T) {
	car := NewCar(4, 1, false)
	now := time.UnixMilli(1_765_000_000_000)
	for i := 0; i < 2000; i++ {
		now = now.Add(time.Second)
		temp, _ := field(t, car.Step(now, time.Second), protos.Field_ModuleTempMax)
		if temp >= 60 {
			t.Fatalf("step %d: healthy car reported %.1f°C", i, temp)
		}
	}
}

func TestBatteryStaysInRange(t *testing.T) {
	car := NewCar(5, 1, false)
	now := time.UnixMilli(1_765_000_000_000)
	for i := 0; i < 2000; i++ {
		now = now.Add(time.Second)
		soc, ok := field(t, car.Step(now, time.Second), protos.Field_Soc)
		if !ok {
			t.Fatal("payload has no Soc")
		}
		if soc < 0 || soc > 100 {
			t.Fatalf("step %d: Soc = %.2f, outside [0,100]", i, soc)
		}
	}
}

func TestPayloadCarriesAllFields(t *testing.T) {
	p := NewCar(6, 1, false).Step(time.UnixMilli(1_765_000_000_000), time.Second)
	if p.GetVin() != "SIM00000000000006" {
		t.Fatalf("payload VIN = %q", p.GetVin())
	}
	want := map[protos.Field]bool{
		protos.Field_Soc: false, protos.Field_Location: false, protos.Field_VehicleSpeed: false,
		protos.Field_ModuleTempMax: false, protos.Field_Odometer: false, protos.Field_DetailedChargeState: false,
	}
	for _, d := range p.GetData() {
		if _, ok := want[d.GetKey()]; ok {
			want[d.GetKey()] = true
		}
	}
	for k, seen := range want {
		if !seen {
			t.Errorf("payload is missing field %v", k)
		}
	}
}
