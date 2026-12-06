package sim

import (
	"sync"

	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"

	"pitwall/internal/wire"
)

// Outbox holds the messages a car has created but the gateway has not yet
// acknowledged. A message leaves the outbox only when its ack arrives, so if
// the connection breaks the car still has everything that might have been
// lost and can send it again.
//
// It is safe for concurrent use: one goroutine adds while another acks.
type Outbox struct {
	mu       sync.Mutex
	pending  []*protos.Payload // oldest first
	acked    int
	ackedSum uint64 // fingerprint of exactly which messages were acknowledged
}

func NewOutbox() *Outbox { return &Outbox{} }

// Add stores a newly created message.
func (o *Outbox) Add(p *protos.Payload) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pending = append(o.pending, p)
}

// Ack removes the message created at createdMs. It reports false when there is
// no such message, which happens when an ack arrives twice.
func (o *Outbox) Ack(createdMs int64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i, p := range o.pending {
		if wire.CreatedMs(p) == createdMs {
			o.pending = append(o.pending[:i], o.pending[i+1:]...)
			o.acked++
			o.ackedSum += wire.MixID(createdMs) // wraps around on overflow, on purpose
			return true
		}
	}
	return false
}

// Pending returns copies of every unacknowledged message, oldest first, each
// marked is_resend. This is what a car sends right after reconnecting.
func (o *Outbox) Pending() []*protos.Payload {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]*protos.Payload, 0, len(o.pending))
	for _, p := range o.pending {
		c := proto.Clone(p).(*protos.Payload)
		c.IsResend = true
		out = append(out, c)
	}
	return out
}

// Len is how many messages are still waiting for an ack.
func (o *Outbox) Len() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.pending)
}

// Acked is how many messages have been acknowledged so far.
func (o *Outbox) Acked() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.acked
}

// AckedSum is a fingerprint of exactly which messages have been acknowledged.
// See wire.MixID.
func (o *Outbox) AckedSum() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ackedSum
}
