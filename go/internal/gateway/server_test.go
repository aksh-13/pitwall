package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"pitwall/internal/wire"
)

// call is one Publish the gateway made.
type call struct {
	ctx   context.Context
	vin   string
	value []byte
	done  func(error)
}

// fakePublisher stands in for Kafka. It records every Publish and lets the
// test decide when, and whether, Kafka "confirms" it.
type fakePublisher struct{ calls chan call }

func (f *fakePublisher) Publish(ctx context.Context, vin string, value []byte, done func(error)) {
	f.calls <- call{ctx: ctx, vin: vin, value: value, done: done}
}

// client is a test car. A background goroutine reads everything the gateway
// sends, because a websocket connection is unusable after a read timeout.
type client struct {
	conn   *websocket.Conn
	acks   chan int64
	closed chan error
}

func setup(t *testing.T) (*fakePublisher, *client) {
	t.Helper()
	pub := &fakePublisher{calls: make(chan call, 1000)}
	srv := httptest.NewServer(NewServer(pub))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	c := &client{conn: conn, acks: make(chan int64, 1000), closed: make(chan error, 1)}
	go func() {
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				c.closed <- err
				return
			}
			var a wire.Ack
			if json.Unmarshal(data, &a) == nil {
				c.acks <- a.Ack
			}
		}
	}()
	return pub, c
}

func payload(t *testing.T, vin string, ms int64) []byte {
	t.Helper()
	p := &protos.Payload{Vin: vin}
	if ms != 0 {
		p.CreatedAt = timestamppb.New(time.UnixMilli(ms))
	}
	b, err := proto.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (c *client) send(t *testing.T, frame []byte) {
	t.Helper()
	if err := c.conn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func nextCall(t *testing.T, pub *fakePublisher) call {
	t.Helper()
	select {
	case c := <-pub.calls:
		return c
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not publish within 2s")
		return call{}
	}
}

func expectAck(t *testing.T, c *client, want int64) {
	t.Helper()
	select {
	case got := <-c.acks:
		if got != want {
			t.Fatalf("ack = %d, want %d", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("no ack for %d within 2s", want)
	}
}

func expectNoAck(t *testing.T, c *client) {
	t.Helper()
	select {
	case got := <-c.acks:
		t.Fatalf("unexpected ack %d", got)
	case <-time.After(100 * time.Millisecond):
	}
}

func expectNoPublish(t *testing.T, pub *fakePublisher) {
	t.Helper()
	select {
	case c := <-pub.calls:
		t.Fatalf("unexpected publish for vin %q", c.vin)
	case <-time.After(100 * time.Millisecond):
	}
}

const vin = "SIM00000000000001"

func TestAckOnlyAfterPublishConfirmed(t *testing.T) {
	pub, c := setup(t)
	c.send(t, payload(t, vin, 1000))

	pc := nextCall(t, pub)
	expectNoAck(t, c) // Kafka has not confirmed yet, so the car must not hear anything.

	pc.done(nil)
	expectAck(t, c, 1000)
}

func TestPublishesVinKeyAndOriginalBytes(t *testing.T) {
	pub, c := setup(t)
	frame := payload(t, vin, 1000)
	c.send(t, frame)

	pc := nextCall(t, pub)
	if pc.vin != vin {
		t.Errorf("published key = %q, want %q", pc.vin, vin)
	}
	if !bytes.Equal(pc.value, frame) {
		t.Error("published value is not the exact bytes the car sent")
	}
}

func TestAcksInOrderForManyFrames(t *testing.T) {
	pub, c := setup(t)
	for i := int64(1); i <= 100; i++ {
		c.send(t, payload(t, vin, i*1000))
	}
	for i := int64(1); i <= 100; i++ {
		pc := nextCall(t, pub)
		var p protos.Payload
		if err := proto.Unmarshal(pc.value, &p); err != nil {
			t.Fatal(err)
		}
		if got := wire.CreatedMs(&p); got != i*1000 {
			t.Fatalf("publish %d carried created_ms %d, want %d: frames were reordered", i, got, i*1000)
		}
		pc.done(nil)
	}
	for i := int64(1); i <= 100; i++ {
		expectAck(t, c, i*1000)
	}
}

func TestGarbageFrameIsDropped(t *testing.T) {
	pub, c := setup(t)
	c.send(t, []byte{0xff, 0x00, 0x13})
	expectNoPublish(t, pub)
	expectNoAck(t, c)

	// The connection must survive the bad frame.
	c.send(t, payload(t, vin, 2000))
	nextCall(t, pub).done(nil)
	expectAck(t, c, 2000)
}

func TestEmptyVinOrNoTimestampIsDropped(t *testing.T) {
	pub, c := setup(t)

	c.send(t, payload(t, "", 1000)) // no VIN
	expectNoPublish(t, pub)
	c.send(t, payload(t, "SHORT", 1000)) // VIN is not 17 characters
	expectNoPublish(t, pub)
	c.send(t, payload(t, vin, 0)) // no created_at
	expectNoPublish(t, pub)
	expectNoAck(t, c)

	c.send(t, payload(t, vin, 3000))
	nextCall(t, pub).done(nil)
	expectAck(t, c, 3000)
}

func TestTextFrameIsDropped(t *testing.T) {
	pub, c := setup(t)
	if err := c.conn.WriteMessage(websocket.TextMessage, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	expectNoPublish(t, pub)
	expectNoAck(t, c)
}

// If Kafka refuses message k, later messages from the same connection must not
// be stored either. Otherwise k+1 could reach Kafka from this gateway before
// the car's resend of k arrives through another one, and the processor would
// then drop k as "not newer": an acknowledged message silently lost.
func TestPublishErrorCancelsLaterPublishesOnThatConnection(t *testing.T) {
	pub, c := setup(t)
	c.send(t, payload(t, vin, 1000))
	c.send(t, payload(t, vin, 2000))
	first, second := nextCall(t, pub), nextCall(t, pub)
	if second.ctx.Err() != nil {
		t.Fatal("the second publish was cancelled before anything failed")
	}

	first.done(errors.New("kafka is down"))

	select {
	case <-second.ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("a publish error did not cancel the later publish from the same connection")
	}
}

// A car hanging up is not an error. Messages it already handed over are valid
// and must still be stored; the car's resend only creates harmless duplicates.
func TestDisconnectDoesNotCancelInFlightPublishes(t *testing.T) {
	pub, c := setup(t)
	c.send(t, payload(t, vin, 1000))
	pc := nextCall(t, pub)

	c.conn.Close()
	time.Sleep(150 * time.Millisecond)

	if pc.ctx.Err() != nil {
		t.Fatal("closing the connection cancelled a publish that was already under way")
	}
	pc.done(nil) // must not panic even though the car is gone
}

func TestPublishErrorClosesConnection(t *testing.T) {
	pub, c := setup(t)
	c.send(t, payload(t, vin, 1000))
	nextCall(t, pub).done(errors.New("kafka is down"))

	select {
	case <-c.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("connection was not closed after a publish error")
	}
	select {
	case got := <-c.acks:
		t.Fatalf("got ack %d for a message Kafka never confirmed", got)
	default:
	}
}
