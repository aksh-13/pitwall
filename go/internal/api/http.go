package api

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// The dashboard is one HTML file, compiled into the binary.
//
//go:embed web/index.html
var dashboard []byte

type handler struct {
	store *Store
	ns    string
}

// NewHandler returns the API's HTTP routes:
//
//	GET /                    the dashboard page
//	GET /api/vehicles        every car
//	GET /api/vehicles/{vin}  one car
//	GET /api/alerts?limit=N  recent alerts, newest first (default 100)
//	GET /api/stats           fleet summary
//	GET /api/stream          live updates, one snapshot per second
//	GET /healthz, /metrics
func NewHandler(store *Store, namespace string) http.Handler {
	h := &handler{store: store, ns: namespace}

	reg := prometheus.NewRegistry()
	gauge := func(name, help string, value func() float64) {
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, value))
	}
	gauge("pitwall_api_cars", "Cars the API knows about.", func() float64 { return float64(store.Stats().Cars) })
	gauge("pitwall_api_cars_online", "Cars seen in the last 30 seconds.", func() float64 { return float64(store.Stats().Online) })
	gauge("pitwall_api_processor_lag", "Telemetry messages the processors have not committed yet.", func() float64 { return float64(store.Stats().Lag) })
	gauge("pitwall_api_processors", "Processors in the consumer group.", func() float64 { return float64(store.Stats().Processors) })

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", h.dashboard)
	mux.HandleFunc("GET /api/vehicles", h.vehicles)
	mux.HandleFunc("GET /api/vehicles/{vin}", h.vehicle)
	mux.HandleFunc("GET /api/alerts", h.alerts)
	mux.HandleFunc("GET /api/stats", h.stats)
	mux.HandleFunc("GET /api/stream", h.stream)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (h *handler) dashboard(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(dashboard)
}

func (h *handler) vehicles(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, h.store.Vehicles())
}

func (h *handler) vehicle(w http.ResponseWriter, r *http.Request) {
	v, ok := h.store.Vehicle(r.PathValue("vin"))
	if !ok {
		http.Error(w, "no such vehicle", http.StatusNotFound)
		return
	}
	writeJSON(w, v)
}

func (h *handler) alerts(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			http.Error(w, "limit must be a positive whole number", http.StatusBadRequest)
			return
		}
		limit = n
	}
	writeJSON(w, h.store.Alerts(limit))
}

func (h *handler) statsNow() Stats {
	st := h.store.Stats()
	st.Namespace = h.ns
	return st
}

func (h *handler) stats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, h.statsNow())
}

// stream keeps the connection open and pushes the whole fleet once a second
// using server-sent events: lines that start with "data: " followed by a
// blank line. A browser reads them with the built-in EventSource.
func (h *handler) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	send := func() error {
		data, err := json.Marshal(map[string]any{
			"stats":  h.statsNow(),
			"cars":   h.store.Vehicles(),
			"alerts": h.store.Alerts(50),
		})
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	if send() != nil {
		return
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-r.Context().Done():
			return // the browser went away
		case <-tick.C:
			if send() != nil {
				return
			}
		}
	}
}
