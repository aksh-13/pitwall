package sim

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/gorilla/websocket"
	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"

	"pitwall/internal/wire"
)

// Config is how a simulated car talks to the gateways.
type Config struct {
	Gateways       []string      // WebSocket addresses, for example ws://localhost:8081/ws
	Rate           float64       // messages per second
	DrainTimeout   time.Duration // how long to wait for outstanding acks once the run ends
	ReconnectDelay time.Duration // pause before trying another gateway (default 500ms)
	StartDelay     time.Duration // wait before the first connection, to spread cars out
}

// link is one live connection to a gateway.
type link struct {
	conn *websocket.Conn
	lost chan struct{} // closed when the connection breaks
}

// dial connects to a gateway and starts a goroutine that feeds acks into box.
func dial(url string, box *Outbox) (*link, error) {
	d := websocket.Dialer{HandshakeTimeout: 3 * time.Second}
	conn, _, err := d.Dial(url, nil)
	if err != nil {
		return nil, err
	}
	l := &link{conn: conn, lost: make(chan struct{})}
	go func() {
		defer close(l.lost)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var a wire.Ack
			if json.Unmarshal(data, &a) == nil && a.Ack != 0 {
				// The gateway confirmed this message is in Kafka: forget it.
				box.Ack(a.Ack)
			}
		}
	}()
	return l, nil
}

func (l *link) send(p *protos.Payload) error {
	data, err := proto.Marshal(p)
	if err != nil {
		return err
	}
	return l.conn.WriteMessage(websocket.BinaryMessage, data)
}

// RunCar drives one car until ctx ends, then waits for outstanding acks.
//
// The car creates a message on every tick whether or not it is connected.
// Every message goes into the outbox first and stays there until acked. After
// any (re)connection the car first resends everything still in the outbox,
// oldest first, and only then carries on with new messages. That is what
// makes a gateway crash harmless.
func RunCar(ctx context.Context, car *Car, box *Outbox, cfg Config) error {
	if len(cfg.Gateways) == 0 {
		return errors.New("sim: no gateways configured")
	}
	if cfg.Rate <= 0 {
		return errors.New("sim: rate must be positive")
	}
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 500 * time.Millisecond
	}

	if cfg.StartDelay > 0 {
		select {
		case <-time.After(cfg.StartDelay):
		case <-ctx.Done():
			return nil
		}
	}

	interval := time.Duration(float64(time.Second) / cfg.Rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	// A slow heartbeat used only while disconnected or draining, so the loop
	// wakes up to retry the connection or to notice the outbox is empty.
	poll := time.NewTicker(cfg.ReconnectDelay)
	defer poll.Stop()

	var (
		cur       *link
		gateway   = car.index // each car starts on a different gateway
		nextDial  time.Time
		draining  bool
		drainEnd  time.Time
		ticks     = ticker.C
		runEnding = ctx.Done()
	)
	drop := func() {
		if cur != nil {
			cur.conn.Close()
			cur = nil
		}
		gateway++ // try the next gateway in the list
		nextDial = time.Now().Add(cfg.ReconnectDelay)
	}
	defer func() {
		if cur != nil {
			cur.conn.Close()
		}
	}()

	for {
		if cur == nil && !time.Now().Before(nextDial) {
			l, err := dial(cfg.Gateways[gateway%len(cfg.Gateways)], box)
			if err != nil {
				drop()
			} else {
				cur = l
				// Resend whatever was never acknowledged, oldest first.
				for _, p := range box.Pending() {
					if cur.send(p) != nil {
						drop()
						break
					}
				}
			}
		}

		if draining && (box.Len() == 0 || time.Now().After(drainEnd)) {
			return nil
		}

		var lost <-chan struct{}
		var wake <-chan time.Time
		if cur != nil {
			lost = cur.lost
		}
		if cur == nil || draining {
			wake = poll.C
		}

		select {
		case <-runEnding:
			// The run is over: stop creating messages, keep the connection
			// and wait for the acks that are still on their way.
			draining = true
			drainEnd = time.Now().Add(cfg.DrainTimeout)
			ticks, runEnding = nil, nil
			poll.Reset(20 * time.Millisecond)
		case now := <-ticks:
			p := car.Step(now, interval)
			box.Add(p)
			if cur != nil && cur.send(p) != nil {
				drop()
			}
		case <-lost:
			drop()
		case <-wake:
		}
	}
}
