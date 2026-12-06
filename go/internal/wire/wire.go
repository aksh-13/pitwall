// Package wire defines what travels between a car and a gateway.
//
// Car to gateway: one WebSocket binary frame per message. The frame is a
// serialized protobuf Payload (the schema in proto/vehicle_data.proto).
//
// Gateway to car: one WebSocket text frame per confirmed message, containing
// an Ack as JSON, for example {"ack":1765000000123}.
package wire

import "github.com/teslamotors/fleet-telemetry/protos"

// Ack tells a car "the message you created at this time is safely in Kafka".
// The time is the message's created_at in Unix milliseconds. A car never
// creates two messages with the same timestamp, so the timestamp works as the
// message's ID.
type Ack struct {
	Ack int64 `json:"ack"`
}

// CreatedMs returns a payload's created_at in Unix milliseconds, or 0 when the
// payload has no timestamp.
func CreatedMs(p *protos.Payload) int64 {
	if p.GetCreatedAt() == nil {
		return 0
	}
	return p.GetCreatedAt().AsTime().UnixMilli()
}

// MixID scrambles a message ID (its created_at in milliseconds) into a
// well-spread 64-bit number. Both ends keep a running sum of these: the
// simulator over the messages it had acknowledged, the processor over the
// events it applied. Equal sums mean the same set of messages, each counted
// once. A count alone could not tell "one lost and another counted twice"
// from "all correct"; the sum can.
//
// This is the splitmix64 finalizer. The Rust processor has the same function
// (mix_id in processor/src/twin.rs) and the two must stay identical.
func MixID(createdMs int64) uint64 {
	z := uint64(createdMs) + 0x9E3779B97F4A7C15
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}
