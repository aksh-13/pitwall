package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func testServer(t *testing.T) (*Store, *httptest.Server) {
	t.Helper()
	s := newTestStore()
	srv := httptest.NewServer(NewHandler(s, "testns"))
	t.Cleanup(srv.Close)
	return s, srv
}

func get(t *testing.T, url string) (*http.Response, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var sb strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		sb.Write(buf[:n])
		if err != nil {
			break
		}
	}
	return resp, sb.String()
}

func TestVehiclesEndpoint(t *testing.T) {
	s, srv := testServer(t)
	s.PutTwin(twinSeen("SIM00000000000001", time.Second, 3))

	resp, body := get(t, srv.URL+"/api/vehicles")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var cars []map[string]any
	if err := json.Unmarshal([]byte(body), &cars); err != nil {
		t.Fatalf("not a JSON array: %v\n%s", err, body)
	}
	if len(cars) != 1 || cars[0]["vin"] != "SIM00000000000001" {
		t.Fatalf("cars = %v", cars)
	}
	if cars[0]["online"] != true {
		t.Errorf(`"online" = %v, want true`, cars[0]["online"])
	}
	if cars[0]["applied"] != float64(3) {
		t.Errorf(`"applied" = %v, want 3`, cars[0]["applied"])
	}
}

func TestEmptyVehiclesIsAnEmptyArray(t *testing.T) {
	_, srv := testServer(t)
	_, body := get(t, srv.URL+"/api/vehicles")
	if strings.TrimSpace(body) != "[]" {
		t.Errorf("body = %q, want [] (not null) so the dashboard can loop over it", body)
	}
}

func TestOneVehicle(t *testing.T) {
	s, srv := testServer(t)
	s.PutTwin(twinSeen("SIM00000000000001", time.Second, 3))

	resp, body := get(t, srv.URL+"/api/vehicles/SIM00000000000001")
	if resp.StatusCode != 200 || !strings.Contains(body, `"vin":"SIM00000000000001"`) {
		t.Fatalf("status %d body %s", resp.StatusCode, body)
	}
}

func TestUnknownVehicleIs404(t *testing.T) {
	_, srv := testServer(t)
	resp, _ := get(t, srv.URL+"/api/vehicles/SIM00000000009999")
	if resp.StatusCode != 404 {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}

func TestAlertsLimit(t *testing.T) {
	s, srv := testServer(t)
	for i := int64(1); i <= 5; i++ {
		s.AddAlert(alertAt("A", i))
	}

	_, body := get(t, srv.URL+"/api/alerts?limit=2")
	var alerts []map[string]any
	if err := json.Unmarshal([]byte(body), &alerts); err != nil {
		t.Fatal(err)
	}
	if len(alerts) != 2 {
		t.Errorf("limit=2 returned %d alerts", len(alerts))
	}

	for _, bad := range []string{"abc", "0", "-1"} {
		resp, _ := get(t, srv.URL+"/api/alerts?limit="+bad)
		if resp.StatusCode != 400 {
			t.Errorf("limit=%s: status = %d, want 400", bad, resp.StatusCode)
		}
	}
}

func TestStatsEndpoint(t *testing.T) {
	s, srv := testServer(t)
	s.PutTwin(twinSeen("A", time.Second, 7))
	s.SetGroup(12, 2)

	_, body := get(t, srv.URL+"/api/stats")
	var st map[string]any
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"cars", "online", "applied_total", "events_per_sec", "lag", "processors", "alerts_total", "namespace"} {
		if _, ok := st[key]; !ok {
			t.Errorf("stats is missing %q: %s", key, body)
		}
	}
	if st["lag"] != float64(12) || st["namespace"] != "testns" {
		t.Errorf("stats = %s", body)
	}
}

func TestDashboardServed(t *testing.T) {
	_, srv := testServer(t)
	resp, body := get(t, srv.URL+"/")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("Content-Type = %q, want text/html", ct)
	}
	if !strings.Contains(body, "Pitwall") {
		t.Error("dashboard page does not mention Pitwall")
	}
}

func TestStreamSendsSnapshot(t *testing.T) {
	s, srv := testServer(t)
	s.PutTwin(twinSeen("SIM00000000000001", time.Second, 3))

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(srv.URL + "/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}
	// The first snapshot is sent immediately, without waiting a second.
	buf := make([]byte, 8192)
	n, _ := resp.Body.Read(buf)
	first := string(buf[:n])
	if !strings.HasPrefix(first, "data: ") || !strings.Contains(first, `"stats"`) || !strings.Contains(first, `"cars"`) {
		t.Errorf("first stream message = %q", first)
	}
}
