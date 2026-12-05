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
