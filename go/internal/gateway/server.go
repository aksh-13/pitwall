// Package gateway is the front door for cars.
//
// A car opens a WebSocket connection and sends telemetry messages. For each
// message the gateway does three things, in this order:
//
//  1. checks the message is valid,
//  2. writes it to Kafka and waits for Kafka to confirm,
//  3. sends the car an acknowledgement ("ack").
//
// The order is the whole point. The car keeps a message until it is acked, so
// if the gateway dies anywhere before step 3 the car sends it again and nothing
// is lost. The gateway keeps no state of its own, which is why two copies can
// run side by side.
package gateway

import (
	"context"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"

	"pitwall/internal/wire"
)

// Publisher writes one message to durable storage (Kafka in production, a fake
// in tests). It must call done exactly once: with nil when the message is
// safely stored, or with an error when it is not. done may be called from any
// goroutine.
type Publisher interface {
	Publish(ctx context.Context, vin string, value []byte, done func(error))
}

// vinLength is the length of every vehicle identification number.
const vinLength = 17

// Server is an http.Handler serving /ws, /healthz and /metrics.
type Server struct {
	pub      Publisher
	mux      *http.ServeMux
	upgrader websocket.Upgrader

	connections   prometheus.Gauge
	received      prometheus.Counter
	published     prometheus.Counter
	rejected      prometheus.Counter
	publishErrors prometheus.Counter
}

func NewServer(pub Publisher) *Server {
	reg := prometheus.NewRegistry()
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
		reg.MustRegister(c)
		return c
	}
	s := &Server{
		pub: pub,
		mux: http.NewServeMux(),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 1024,
			// Cars are not browsers, so there is no page origin to check.
			CheckOrigin: func(*http.Request) bool { return true },
		},
		connections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pitwall_gateway_connections", Help: "Cars connected right now.",
		}),
		received:      counter("pitwall_gateway_frames_received_total", "Frames received from cars."),
		published:     counter("pitwall_gateway_published_total", "Messages Kafka confirmed."),
		rejected:      counter("pitwall_gateway_rejected_total", "Invalid frames dropped."),
		publishErrors: counter("pitwall_gateway_publish_errors_total", "Messages Kafka did not confirm."),
	}
	reg.MustRegister(s.connections)

	s.mux.HandleFunc("/ws", s.handleWS)
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	s.mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// handleWS serves one car for as long as its connection lasts.
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return // Upgrade has already replied with an error.
	}
	defer conn.Close()
	s.connections.Inc()
	defer s.connections.Dec()

	// Acks are written from Kafka's callback goroutine, and a websocket
	// connection allows only one writer at a time, so writes take this lock.
	var writeMu sync.Mutex

	// Every publish from this connection carries this context. It is
	// cancelled only when Kafka refuses a message, never when the car simply
	// hangs up. See the error branch below for why.
	ctx, abandon := context.WithCancel(context.Background())
	// Once the car is gone and every publish it started has finished one way
	// or the other, the context has no more work to do and is released.
	var pending sync.WaitGroup
	defer func() {
		go func() {
			pending.Wait()
			abandon()
		}()
	}()

	for {
		kind, frame, err := conn.ReadMessage()
		if err != nil {
			return // The car went away. Anything unacked it will resend.
		}
		s.received.Inc()

		createdMs, vin, ok := validate(kind, frame)
		if !ok {
			// Drop it and say nothing. An ack would be a lie, and closing the
			// connection would punish a car for one bad frame.
			s.rejected.Inc()
			continue
		}

		// Publish is called in the order frames arrive, and the publisher
		// keeps that order per car, so one car's messages stay in order.
		// The frame is stored exactly as the car sent it.
		if ctx.Err() != nil {
			return // an earlier message failed; this connection is finished
		}
		pending.Add(1)
		s.pub.Publish(ctx, vin, frame, func(err error) {
			defer pending.Done()
			if err != nil {
				// Kafka did not take this message. Two things must happen.
				//
				// First, give up on every later message from this connection
				// that has not been stored yet. If message 5 failed but
				// message 6 were stored, the car's resend of 5 would arrive
				// after 6, and the processor would drop 5 as "not newer".
				//
				// Second, hang up, so the car reconnects (maybe to the other
				// gateway) and resends everything unacknowledged, in order.
				s.publishErrors.Inc()
				abandon()
				conn.Close()
				return
			}
			s.published.Inc()
			writeMu.Lock()
			defer writeMu.Unlock()
			// If this write fails the car simply never sees the ack and
			// resends later; the processor drops the duplicate.
			_ = conn.WriteJSON(wire.Ack{Ack: createdMs})
		})
	}
}

// validate checks a frame is a telemetry message we can accept, and returns
// the two things the gateway needs from it.
func validate(kind int, frame []byte) (createdMs int64, vin string, ok bool) {
	if kind != websocket.BinaryMessage {
		return 0, "", false
	}
	var p protos.Payload
	if err := proto.Unmarshal(frame, &p); err != nil {
		return 0, "", false
	}
	createdMs = wire.CreatedMs(&p)
	if len(p.GetVin()) != vinLength || createdMs <= 0 {
		return 0, "", false
	}
	return createdMs, p.GetVin(), true
}
