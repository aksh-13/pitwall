package config

import "testing"

func TestNamesDeriveFromNamespace(t *testing.T) {
	t.Setenv("PITWALL_TELEMETRY_TOPIC", "")
	// With the default namespace the names are the ones in the design doc.
	if got := TelemetryTopic("pitwall"); got != "pitwall_V" {
		t.Errorf("TelemetryTopic = %q", got)
	}
	if got := TwinsTopic("pitwall"); got != "pitwall_twins" {
		t.Errorf("TwinsTopic = %q", got)
	}
	if got := AlertsTopic("pitwall"); got != "pitwall_alerts" {
		t.Errorf("AlertsTopic = %q", got)
	}
	if got := ProcessorGroup("pitwall"); got != "pitwall-processor" {
		t.Errorf("ProcessorGroup = %q", got)
	}
}

// Reading someone else's telemetry topic must not drag Pitwall's own output
// topics into their naming scheme. Tesla's Fleet Telemetry server owns
// tesla_V, tesla_alerts and tesla_connectivity; Pitwall must only read
// tesla_V and keep writing to its own topics.
func TestTelemetryTopicCanBeOverriddenWithoutMovingOutputs(t *testing.T) {
	t.Setenv("PITWALL_TELEMETRY_TOPIC", "tesla_V")
	if got := TelemetryTopic("pitwall"); got != "tesla_V" {
		t.Errorf("TelemetryTopic = %q, want the override tesla_V", got)
	}
	if got := TwinsTopic("pitwall"); got != "pitwall_twins" {
		t.Errorf("TwinsTopic = %q, want pitwall_twins", got)
	}
	if got := AlertsTopic("pitwall"); got != "pitwall_alerts" {
		t.Errorf("AlertsTopic = %q, want pitwall_alerts", got)
	}
	if got := ProcessorGroup("pitwall"); got != "pitwall-processor" {
		t.Errorf("ProcessorGroup = %q", got)
	}
}

func TestEnvFallsBackToDefault(t *testing.T) {
	t.Setenv("PITWALL_TEST_VALUE", "")
	if got := Env("PITWALL_TEST_VALUE", "fallback"); got != "fallback" {
		t.Errorf("Env with empty value = %q, want fallback", got)
	}
	t.Setenv("PITWALL_TEST_VALUE", "set")
	if got := Env("PITWALL_TEST_VALUE", "fallback"); got != "set" {
		t.Errorf("Env = %q, want set", got)
	}
}

func TestBrokersSplitsOnComma(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "a:1,b:2")
	got := Brokers()
	if len(got) != 2 || got[0] != "a:1" || got[1] != "b:2" {
		t.Errorf("Brokers = %v", got)
	}
}
