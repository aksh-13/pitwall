package sim

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"

	"pitwall/internal/wire"
)

// frame is one message a test gateway received.
type frame struct {
	conn     int // 1 for the first connection the server accepted, 2 for the second...
	ms       int64
	isResend bool
}

// testGateway is a tiny stand-in for the real gateway. handle decides what to
// do with each connection.
type testGateway struct {
	mu     sync.Mutex
	conns  int
	frames []frame
	srv    *httptest.Server
}

func newTestGateway(t *testing.T, handle func(g *testGateway, connNo int, c *websocket.Conn)) *testGateway {
	t.Helper()
	g := &testGateway{}
	up := websocket.Upgrader{}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		g.mu.Lock()
		g.conns++
		n := g.conns
		g.mu.Unlock()
		handle(g, n, c)
	}))
	t.Cleanup(g.srv.Close)
	return g
}

func (g *testGateway) url() string { return "ws" + strings.TrimPrefix(g.srv.URL, "http") + "/ws" }

// read reads one frame, records it and returns its timestamp.
func (g *testGateway) read(connNo int, c *websocket.Conn) (int64, bool) {
	_, data, err := c.ReadMessage()
	if err != nil {
		return 0, false
	}
	var p protos.Payload
	if proto.Unmarshal(data, &p) != nil {
		return 0, false
	}
	ms := wire.CreatedMs(&p)
	g.mu.Lock()
	g.frames = append(g.frames, frame{conn: connNo, ms: ms, isResend: p.GetIsResend()})
	g.mu.Unlock()
	return ms, true
}

func (g *testGateway) framesOn(connNo int) []frame {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []frame
	for _, f := range g.frames {
		if f.conn == connNo {
			out = append(out, f)
		}
	}
	return out
}

// ackAll acknowledges every frame for as long as the connection lasts.
func ackAll(g *testGateway, connNo int, c *websocket.Conn) {
	for {
		ms, ok := g.read(connNo, c)
		if !ok {
			return
		}
		if c.WriteJSON(wire.Ack{Ack: ms}) != nil {
			return
		}
	}
}

func fastConfig(gateways ...string) Config {
	return Config{Gateways: gateways, Rate: 50, DrainTimeout: 3 * time.Second, ReconnectDelay: 20 * time.Millisecond}
}

func TestResendsPendingOldestFirstAfterReconnect(t *testing.T) {
	g := newTestGateway(t, func(g *testGateway, n int, c *websocket.Conn) {
		if n == 1 {
			// Take three messages and hang up without acknowledging any.
			for i := 0; i < 3; i++ {
				if _, ok := g.read(n, c); !ok {
					return
				}
			}
			return
		}
		ackAll(g, n, c)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	box := NewOutbox()
	if err := RunCar(ctx, NewCar(1, 1, false), box, fastConfig(g.url())); err != nil {
		t.Fatalf("RunCar: %v", err)
	}

	first, second := g.framesOn(1), g.framesOn(2)
	if len(first) != 3 || len(second) < 3 {
		t.Fatalf("got %d frames on connection 1 and %d on connection 2, want 3 and at least 3", len(first), len(second))
	}
	for i := 0; i < 3; i++ {
		if second[i].ms != first[i].ms {
			t.Errorf("resend %d has created_ms %d, want %d (oldest first)", i, second[i].ms, first[i].ms)
		}
		if !second[i].isResend {
			t.Errorf("resend %d is not marked is_resend", i)
		}
	}
	if box.Len() != 0 {
		t.Errorf("outbox still holds %d messages after draining", box.Len())
	}
}

func TestSwitchesGatewayWhenOneIsDown(t *testing.T) {
	live := newTestGateway(t, ackAll)
	// Nothing listens on port 1, so the first gateway in the list is "down".
	cfg := fastConfig("ws://127.0.0.1:1/ws", live.url())

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	box := NewOutbox()
	// Car 2 with two gateways starts on index 2 % 2 = 0, the dead one.
	if err := RunCar(ctx, NewCar(2, 1, false), box, cfg); err != nil {
		t.Fatalf("RunCar: %v", err)
	}
	if len(live.framesOn(1)) == 0 {
		t.Fatal("no messages reached the live gateway")
	}
	if box.Acked() == 0 || box.Len() != 0 {
		t.Fatalf("acked %d, still pending %d; want everything acked", box.Acked(), box.Len())
	}
}

func TestDrainWaitsForAcks(t *testing.T) {
	g := newTestGateway(t, func(g *testGateway, n int, c *websocket.Conn) {
		var writeMu sync.Mutex // a websocket connection allows one writer at a time
		for {
			ms, ok := g.read(n, c)
			if !ok {
				return
			}
			// Slow gateway: acks arrive well after the car wants to stop.
			go func() {
				time.Sleep(300 * time.Millisecond)
				writeMu.Lock()
				defer writeMu.Unlock()
				c.WriteJSON(wire.Ack{Ack: ms})
			}()
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	box := NewOutbox()
	if err := RunCar(ctx, NewCar(1, 1, false), box, fastConfig(g.url())); err != nil {
		t.Fatalf("RunCar: %v", err)
	}
	if box.Acked() == 0 {
		t.Fatal("nothing was acknowledged")
	}
	if box.Len() != 0 {
		t.Fatalf("RunCar returned with %d messages still unacknowledged", box.Len())
	}
}

func TestDrainTimeoutGivesUp(t *testing.T) {
	// A gateway that reads forever and never acknowledges.
	g := newTestGateway(t, func(g *testGateway, n int, c *websocket.Conn) {
		for {
			if _, ok := g.read(n, c); !ok {
				return
			}
		}
	})
	cfg := fastConfig(g.url())
	cfg.DrainTimeout = 200 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	box := NewOutbox()
	start := time.Now()
	if err := RunCar(ctx, NewCar(1, 1, false), box, cfg); err != nil {
		t.Fatalf("RunCar: %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("RunCar took %v, want it to give up soon after the 200ms drain timeout", took)
	}
	if box.Len() == 0 {
		t.Fatal("expected unacknowledged messages to remain so the report can show them")
	}
}

func TestReportCountsPerCar(t *testing.T) {
	a, b := NewOutbox(), NewOutbox()
	for _, ms := range []int64{1, 2, 3} {
		a.Add(msg(ms))
	}
	a.Ack(1)
	a.Ack(2)
	b.Add(msg(1))
	b.Ack(1)

	r := BuildReport(map[string]*Outbox{"SIM00000000000001": a, "SIM00000000000002": b})
	if r.TotalAcked != 3 || r.TotalUnacked != 1 {
		t.Fatalf("totals = acked %d, unacked %d; want 3 and 1", r.TotalAcked, r.TotalUnacked)
	}
	if got := r.Cars["SIM00000000000001"]; got.Acked != 2 || got.Unacked != 1 {
		t.Errorf("car 1 = %+v, want acked 2 unacked 1", got)
	}
	if got := r.Cars["SIM00000000000002"]; got.Acked != 1 || got.Unacked != 0 {
		t.Errorf("car 2 = %+v, want acked 1 unacked 0", got)
	}
}

func TestWriteReportCreatesFolderAndRoundTrips(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new folder", "report.json")
	want := Report{TotalAcked: 5, TotalUnacked: 0, Cars: map[string]CarReport{"SIM00000000000001": {Acked: 5}}}
	if err := WriteReport(path, want); err != nil {
		t.Fatalf("WriteReport: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// The JSON field names are part of the contract with the verify command.
	for _, key := range []string{`"total_acked"`, `"total_unacked"`, `"cars"`, `"acked"`, `"unacked"`} {
		if !strings.Contains(string(data), key) {
			t.Errorf("report JSON is missing %s", key)
		}
	}
	var got Report
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.TotalAcked != 5 || got.Cars["SIM00000000000001"].Acked != 5 {
		t.Errorf("round trip = %+v", got)
	}
}
