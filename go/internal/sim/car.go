// Package sim simulates a fleet of cars that send telemetry to a gateway.
package sim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// What a car is doing right now.
type carState int

const (
	driving carState = iota
	parked
	charging
)

// Tuning for the car model. The numbers are not realistic; they are chosen so
// that a 90-second demo shows cars running low, charging and overheating.
const (
	drainPerSec  = 0.15 // battery % lost per second while driving
	chargePerSec = 0.5  // battery % gained per second while charging
	chargeBelow  = 8.0  // a driving car goes to charge below this %
	chargeUntil  = 80.0 // and leaves the charger at this %
	normalTemp   = 35.0 // °C the battery pack settles at
	faultTemp    = 68.0 // °C a faulty pack climbs towards
)

// Car is one simulated vehicle. It is not safe for concurrent use: one
// goroutine owns each car.
type Car struct {
	index  int
	vin    string
	rng    *rand.Rand
	faulty bool

	state     carState
	stateLeft float64 // seconds until a driving/parked car changes state
	soc       float64 // state of charge: battery level in %
	lat, lon  float64
	heading   float64 // radians
	speed     float64 // km/h
	temp      float64 // hottest battery module, °C
	odometer  float64 // km

	faultIn   float64 // seconds until the next overheat episode starts
	faultLeft float64 // seconds remaining in the current episode

	lastMs int64 // created_at of the previous message
}

// NewCar builds car number index. Two cars built with the same index and seed
// behave identically, which makes runs repeatable.
func NewCar(index int, seed int64, faulty bool) *Car {
	rng := rand.New(rand.NewPCG(uint64(seed), uint64(index)))
	c := &Car{
		index: index,
		// "SIM" + 14 digits = 17 characters, the length of a real VIN, but
		// impossible to mistake for one.
		vin:      fmt.Sprintf("SIM%014d", index),
		rng:      rng,
		faulty:   faulty,
		soc:      12 + rng.Float64()*88,
		lat:      37.2 + rng.Float64()*0.6,
		lon:      -122.4 + rng.Float64()*0.6,
		heading:  rng.Float64() * 2 * math.Pi,
		temp:     normalTemp + rng.Float64()*4 - 2,
		odometer: rng.Float64() * 80000,
		faultIn:  10 + rng.Float64()*30,
	}
	if rng.Float64() < 0.8 {
		c.state = driving
		c.speed = 30 + rng.Float64()*80
		c.stateLeft = 60 + rng.Float64()*240
	} else {
		c.state = parked
		c.stateLeft = 10 + rng.Float64()*50
	}
	return c
}

// VIN returns the car's fake vehicle identification number.
func (c *Car) VIN() string { return c.vin }

// Step moves the car forward by dt and returns the telemetry message it sends
// at time now.
func (c *Car) Step(now time.Time, dt time.Duration) *protos.Payload {
	secs := dt.Seconds()
	c.move(secs)
	c.heat(secs)

	// created_at doubles as the message ID, so it must be different for every
	// message from this car, even if the clock has not moved.
	ms := now.UnixMilli()
	if ms <= c.lastMs {
		ms = c.lastMs + 1
	}
	c.lastMs = ms

	return &protos.Payload{
		Vin:       c.vin,
		CreatedAt: timestamppb.New(time.UnixMilli(ms)),
		Data: []*protos.Datum{
			number(protos.Field_Soc, round(c.soc, 2)),
			{Key: protos.Field_Location, Value: &protos.Value{Value: &protos.Value_LocationValue{
				LocationValue: &protos.LocationValue{Latitude: round(c.lat, 5), Longitude: round(c.lon, 5)},
			}}},
			number(protos.Field_VehicleSpeed, round(c.speed, 1)),
			number(protos.Field_ModuleTempMax, round(c.temp, 1)),
			number(protos.Field_Odometer, round(c.odometer, 2)),
			{Key: protos.Field_DetailedChargeState, Value: &protos.Value{Value: &protos.Value_DetailedChargeStateValue{
				DetailedChargeStateValue: c.chargeState(),
			}}},
		},
	}
}

// move updates driving, parking and charging.
func (c *Car) move(secs float64) {
	switch c.state {
	case driving:
		c.speed = clamp(c.speed+c.rng.NormFloat64()*3*math.Sqrt(secs), 20, 120)
		c.heading += c.rng.NormFloat64() * 0.1 * math.Sqrt(secs)
		km := c.speed * secs / 3600
		c.odometer += km
		c.lat += km / 111 * math.Cos(c.heading)
		c.lon += km / 88 * math.Sin(c.heading)
		c.soc = clamp(c.soc-drainPerSec*secs, 0, 100)
		c.stateLeft -= secs
		if c.soc < chargeBelow {
			c.state, c.speed = charging, 0
		} else if c.stateLeft <= 0 {
			c.state, c.speed = parked, 0
			c.stateLeft = 10 + c.rng.Float64()*50
		}
	case parked:
		c.stateLeft -= secs
		if c.stateLeft <= 0 {
			c.state = driving
			c.speed = 30 + c.rng.Float64()*80
			c.stateLeft = 60 + c.rng.Float64()*240
		}
	case charging:
		c.soc = clamp(c.soc+chargePerSec*secs, 0, 100)
		if c.soc >= chargeUntil {
			c.state = driving
			c.speed = 30 + c.rng.Float64()*80
			c.stateLeft = 60 + c.rng.Float64()*240
		}
	}
}

// heat updates the battery temperature. A healthy pack wanders around
// normalTemp. A faulty pack has episodes where it climbs towards faultTemp and
// then cools down again.
func (c *Car) heat(secs float64) {
	target, pull := normalTemp, 0.1
	if c.faulty {
		if c.faultLeft > 0 {
			c.faultLeft -= secs
			target, pull = faultTemp, 0.2
			if c.faultLeft <= 0 {
				c.faultIn = 30 + c.rng.Float64()*30
			}
		} else {
			c.faultIn -= secs
			if c.faultIn <= 0 {
				c.faultLeft = 30
			}
		}
	}
	// Move a fraction of the way to the target, plus a little noise.
	frac := 1 - math.Pow(1-pull, secs)
	c.temp += (target-c.temp)*frac + c.rng.NormFloat64()*0.3*math.Sqrt(secs)
	c.temp = clamp(c.temp, 15, 75)
	if !c.faulty {
		c.temp = clamp(c.temp, 15, 50)
	}
}

func (c *Car) chargeState() protos.DetailedChargeStateValue {
	if c.state == charging {
		return protos.DetailedChargeStateValue_DetailedChargeStateCharging
	}
	return protos.DetailedChargeStateValue_DetailedChargeStateDisconnected
}

func number(key protos.Field, v float64) *protos.Datum {
	return &protos.Datum{Key: key, Value: &protos.Value{Value: &protos.Value_DoubleValue{DoubleValue: v}}}
}

func clamp(v, lo, hi float64) float64 { return math.Max(lo, math.Min(hi, v)) }

func round(v float64, places int) float64 {
	p := math.Pow(10, float64(places))
	return math.Round(v*p) / p
}
