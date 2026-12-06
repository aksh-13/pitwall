package sim

import (
	"testing"
	"time"

	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/types/known/timestamppb"

	"pitwall/internal/wire"
)

func msg(ms int64) *protos.Payload {
	return &protos.Payload{Vin: "SIM00000000000001", CreatedAt: timestamppb.New(time.UnixMilli(ms))}
}

func pendingMs(o *Outbox) []int64 {
	var out []int64
	for _, p := range o.Pending() {
		out = append(out, wire.CreatedMs(p))
	}
	return out
}

func TestPendingIsOldestFirstAndMarkedResend(t *testing.T) {
	o := NewOutbox()
	m1, m2, m3 := msg(1000), msg(2000), msg(3000)
	o.Add(m1)
	o.Add(m2)
	o.Add(m3)

	got := o.Pending()
	if len(got) != 3 {
		t.Fatalf("Pending() has %d messages, want 3", len(got))
	}
	for i, want := range []int64{1000, 2000, 3000} {
		if ms := wire.CreatedMs(got[i]); ms != want {
			t.Errorf("Pending()[%d] created_ms = %d, want %d", i, ms, want)
		}
		if !got[i].GetIsResend() {
			t.Errorf("Pending()[%d] is not marked is_resend", i)
		}
	}
	// The stored originals must not be changed by asking for the resend copies.
	if m1.GetIsResend() || m2.GetIsResend() || m3.GetIsResend() {
		t.Error("Pending() modified the original messages")
	}
}

func TestAckRemoves(t *testing.T) {
	o := NewOutbox()
	o.Add(msg(1000))
	o.Add(msg(2000))
	o.Add(msg(3000))

	if !o.Ack(2000) {
		t.Fatal("Ack(2000) = false, want true")
	}
	got := pendingMs(o)
	if len(got) != 2 || got[0] != 1000 || got[1] != 3000 {
		t.Fatalf("Pending() after ack = %v, want [1000 3000]", got)
	}
	if o.Acked() != 1 {
		t.Errorf("Acked() = %d, want 1", o.Acked())
	}
	if o.Len() != 2 {
		t.Errorf("Len() = %d, want 2", o.Len())
	}
}

func TestAckUnknownOrRepeated(t *testing.T) {
	o := NewOutbox()
	o.Add(msg(1000))

	if o.Ack(9999) {
		t.Error("Ack of an unknown timestamp returned true")
	}
	if !o.Ack(1000) {
		t.Fatal("first Ack(1000) = false, want true")
	}
	if o.Ack(1000) {
		t.Error("second Ack(1000) returned true")
	}
	if o.Acked() != 1 {
		t.Errorf("Acked() = %d, want 1", o.Acked())
	}
}

// The outbox keeps a fingerprint of exactly which messages were acknowledged:
// the wrapping sum of a scrambled version of each message ID.
func TestAckedSumFingerprintsTheAckedSet(t *testing.T) {
	o := NewOutbox()
	for _, ms := range []int64{1000, 2000, 3000} {
		o.Add(msg(ms))
		o.Ack(ms)
	}
	if got, want := o.AckedSum(), uint64(7533360924822610291); got != want {
		t.Fatalf("AckedSum() = %d, want %d", got, want)
	}

	o.Ack(1000) // a repeated ack
	o.Ack(9999) // an ack for a message that was never sent
	if got, want := o.AckedSum(), uint64(7533360924822610291); got != want {
		t.Errorf("AckedSum() changed to %d after a repeated or unknown ack", got)
	}
}

func TestReportCarriesTheFingerprint(t *testing.T) {
	o := NewOutbox()
	o.Add(msg(1000))
	o.Ack(1000)
	r := BuildReport(map[string]*Outbox{"SIM00000000000001": o})
	if got := r.Cars["SIM00000000000001"].AckedSum; got != wire.MixID(1000) {
		t.Errorf("report acked_sum = %d, want %d", got, wire.MixID(1000))
	}
}
