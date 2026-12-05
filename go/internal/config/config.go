// Package config reads the settings every Pitwall service shares.
package config

import (
	"os"
	"strings"
)

// Env returns an environment variable, or def when it is unset or empty.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// Brokers is the list of Kafka addresses, from KAFKA_BROKERS.
func Brokers() []string {
	return strings.Split(Env("KAFKA_BROKERS", "localhost:9092"), ",")
}

// Namespace is the prefix for every topic name and for the processors'
// consumer group, from PITWALL_NS. A new namespace means new, empty topics.
func Namespace() string { return Env("PITWALL_NS", "pitwall") }

// TelemetryTopic is where raw car telemetry lives: <namespace>_V by default.
//
// PITWALL_TELEMETRY_TOPIC overrides it without touching anything else. That
// is how you would read a topic some other system owns, such as the tesla_V
// topic of a Fleet Telemetry server, while Pitwall keeps writing twins and
// alerts to its own topics.
func TelemetryTopic(ns string) string { return Env("PITWALL_TELEMETRY_TOPIC", ns+"_V") }

// The topics Pitwall writes, and the processors' group, always use the namespace.
func TwinsTopic(ns string) string     { return ns + "_twins" }
func AlertsTopic(ns string) string    { return ns + "_alerts" }
func ProcessorGroup(ns string) string { return ns + "-processor" }
