//! The digital twin: what we currently know about one car.
//!
//! Everything in this file is pure logic. Nothing here talks to Kafka, which
//! is what makes it easy to test: feed readings in, look at the twin and the
//! alerts that come out.

use serde::{Deserialize, Serialize};

use crate::pb;

// Alert thresholds.
/// A battery module at or above this temperature (°C) counts towards overheating.
pub const OVERHEAT_RAISE_C: f64 = 60.0;
/// This many hot readings in a row raise the overheat alert.
pub const OVERHEAT_STREAK: u32 = 3;
/// The overheat alert clears once the temperature drops below this.
pub const OVERHEAT_CLEAR_C: f64 = 55.0;
/// Battery level (%) below which the low-battery alert is raised.
pub const LOW_BATTERY_RAISE: f64 = 10.0;
/// The low-battery alert clears once the level is back at or above this.
pub const LOW_BATTERY_CLEAR: f64 = 15.0;

/// One telemetry message, reduced to the fields Pitwall uses.
/// A field is `None` when the message did not carry it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Reading {
    pub vin: String,
    /// When the car created the message, in Unix milliseconds.
    pub created_ms: i64,
    pub soc: Option<f64>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub speed: Option<f64>,
    pub temp_max: Option<f64>,
    pub odometer: Option<f64>,
    pub charge_state: Option<String>,
}

/// Turns a protobuf `Payload` into a `Reading`.
/// Returns `None` when the message has no VIN or no timestamp, because
/// without those we cannot tell whose it is or whether we have seen it before.
pub fn reading_from_payload(p: &pb::Payload) -> Option<Reading> {
    if p.vin.is_empty() {
        return None;
    }
    let ts = p.created_at.as_ref()?;
    // Reject timestamps that cannot be turned into milliseconds safely.
    if !(0..1_000_000_000).contains(&ts.nanos) {
        return None;
    }
    let created_ms = ts.seconds.checked_mul(1000)?.checked_add(i64::from(ts.nanos) / 1_000_000)?;
    if created_ms <= 0 {
        return None;
    }

    let mut r = Reading { vin: p.vin.clone(), created_ms, ..Default::default() };
    for datum in &p.data {
        let Some(value) = datum.value.as_ref().and_then(|v| v.value.as_ref()) else { continue };
        match pb::Field::try_from(datum.key) {
            Ok(pb::Field::Soc) => r.soc = number(value),
            Ok(pb::Field::VehicleSpeed) => r.speed = number(value),
            Ok(pb::Field::ModuleTempMax) => r.temp_max = number(value),
            Ok(pb::Field::Odometer) => r.odometer = number(value),
            Ok(pb::Field::Location) => {
                if let pb::value::Value::LocationValue(loc) = value {
                    r.lat = Some(loc.latitude);
                    r.lon = Some(loc.longitude);
                }
            }
            Ok(pb::Field::DetailedChargeState) => {
                if let pb::value::Value::DetailedChargeStateValue(v) = value {
                    r.charge_state = pb::DetailedChargeStateValue::try_from(*v)
                        .ok()
                        .map(|s| s.as_str_name().to_string());
                }
            }
            _ => {} // a field Pitwall does not use
        }
    }
    Some(r)
}

/// Scrambles a message ID (its timestamp in milliseconds) into a well-spread
/// 64-bit number. This is the splitmix64 finalizer, and it must stay identical
/// to `MixID` in the Go code (go/internal/wire/wire.go).
pub fn mix_id(created_ms: i64) -> u64 {
    let mut z = (created_ms as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Reads a number however the car chose to send it. Cars may send numbers as
/// typed values or as text, so both are accepted.
fn number(v: &pb::value::Value) -> Option<f64> {
    use pb::value::Value as V;
    match v {
        V::DoubleValue(x) => Some(*x),
        V::FloatValue(x) => Some(f64::from(*x)),
        V::IntValue(x) => Some(f64::from(*x)),
        V::LongValue(x) => Some(*x as f64),
        V::StringValue(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        _ => None,
    }
}

/// The latest known state of one car. This is exactly what gets written to
/// the twins topic as JSON, so the field names are part of the contract with
/// the Go API.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Twin {
    pub vin: String,
    /// The Kafka partition this car's telemetry arrives on.
    pub partition: i32,
    /// Timestamp of the newest reading applied. Anything not newer is a duplicate.
    pub last_created_ms: i64,
    /// How many distinct readings have been applied. Verify checks this.
    pub applied: u64,
    /// A fingerprint of exactly which readings were applied: the wrapping sum
    /// of `mix_id` over their timestamps. Verify compares it with the same
    /// sum kept by the simulator, which catches "right count, wrong events".
    #[serde(default)]
    pub applied_sum: u64,
    pub soc: Option<f64>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub speed: Option<f64>,
    pub temp_max: Option<f64>,
    pub odometer: Option<f64>,
    pub charge_state: Option<String>,
    /// Hot readings in a row so far.
    pub overheat_streak: u32,
    pub overheat_active: bool,
    pub low_battery_active: bool,
    /// Which processor wrote this version.
    pub updated_by: String,
}

/// Something worth telling a human about.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Alert {
    /// `<vin>:<rule>:<created_ms>`. The same event always gets the same ID,
    /// so a reader can recognise a repeat if it ever sees one.
    pub id: String,
    pub vin: String,
    /// `"overheat"` or `"low_battery"`.
    pub rule: String,
    pub created_ms: i64,
    /// The reading that triggered the alert (°C or %).
    pub value: f64,
}

/// What happened when a reading was offered to a twin.
#[derive(Debug, PartialEq)]
pub enum Applied {
    /// Already seen: the twin did not change.
    Duplicate,
    /// The twin changed. The list holds any alerts this reading raised.
    Updated(Vec<Alert>),
}

impl Twin {
    pub fn new(vin: &str, partition: i32) -> Twin {
        Twin {
            vin: vin.to_string(),
            partition,
            last_created_ms: 0,
            applied: 0,
            applied_sum: 0,
            soc: None,
            lat: None,
            lon: None,
            speed: None,
            temp_max: None,
            odometer: None,
            charge_state: None,
            overheat_streak: 0,
            overheat_active: false,
            low_battery_active: false,
            updated_by: String::new(),
        }
    }

    /// Applies one reading.
    ///
    /// The duplicate check handles a car sending the same message twice, which
    /// happens when a gateway dies after storing a message but before
    /// acknowledging it. Because each car's timestamps only go up, "not newer
    /// than what I have" means "seen it", and the reading is ignored.
    pub fn apply(&mut self, r: &Reading, processor_id: &str) -> Applied {
        if r.created_ms <= self.last_created_ms {
            return Applied::Duplicate;
        }
        self.last_created_ms = r.created_ms;
        self.applied += 1;
        self.applied_sum = self.applied_sum.wrapping_add(mix_id(r.created_ms));
        self.updated_by = processor_id.to_string();

        // Fields the message carried overwrite; the rest keep their value.
        if r.soc.is_some() {
            self.soc = r.soc;
        }
        if r.lat.is_some() {
            self.lat = r.lat;
        }
        if r.lon.is_some() {
            self.lon = r.lon;
        }
        if r.speed.is_some() {
            self.speed = r.speed;
        }
        if r.temp_max.is_some() {
            self.temp_max = r.temp_max;
        }
        if r.odometer.is_some() {
            self.odometer = r.odometer;
        }
        if r.charge_state.is_some() {
            self.charge_state = r.charge_state.clone();
        }

        let mut alerts = Vec::new();

        // Overheat: three hot readings in a row raise it. It stays active
        // until the pack is clearly cool again, so a pack hovering around 60
        // does not raise a new alert every few seconds.
        if let Some(t) = r.temp_max {
            if t >= OVERHEAT_RAISE_C {
                self.overheat_streak += 1;
                if self.overheat_streak >= OVERHEAT_STREAK && !self.overheat_active {
                    self.overheat_active = true;
                    alerts.push(self.alert("overheat", r.created_ms, t));
                }
            } else {
                self.overheat_streak = 0;
                if t < OVERHEAT_CLEAR_C {
                    self.overheat_active = false;
                }
            }
        }

        // Low battery: same idea, with a gap between raise (10) and clear (15).
        if let Some(s) = r.soc {
            if s < LOW_BATTERY_RAISE {
                if !self.low_battery_active {
                    self.low_battery_active = true;
                    alerts.push(self.alert("low_battery", r.created_ms, s));
                }
            } else if s >= LOW_BATTERY_CLEAR {
                self.low_battery_active = false;
            }
        }

        Applied::Updated(alerts)
    }

    fn alert(&self, rule: &str, created_ms: i64, value: f64) -> Alert {
        Alert {
            id: format!("{}:{}:{}", self.vin, rule, created_ms),
            vin: self.vin.clone(),
            rule: rule.to_string(),
            created_ms,
            value,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb;

    const VIN: &str = "SIM00000000000001";

    /// A reading with only a timestamp; tests fill in the fields they care about.
    fn reading(created_ms: i64) -> Reading {
        Reading { vin: VIN.into(), created_ms, ..Default::default() }
    }
    fn temp(created_ms: i64, t: f64) -> Reading {
        Reading { temp_max: Some(t), ..reading(created_ms) }
    }
    fn soc(created_ms: i64, s: f64) -> Reading {
        Reading { soc: Some(s), ..reading(created_ms) }
    }
    fn alerts(a: Applied) -> Vec<Alert> {
        match a {
            Applied::Updated(alerts) => alerts,
            Applied::Duplicate => panic!("expected the reading to be applied, got Duplicate"),
        }
    }

    #[test]
    fn older_or_equal_timestamp_is_duplicate() {
        let mut t = Twin::new(VIN, 3);
        t.apply(&soc(1000, 50.0), "p1");
        let before = t.clone();

        assert!(matches!(t.apply(&soc(1000, 99.0), "p1"), Applied::Duplicate));
        assert!(matches!(t.apply(&soc(999, 99.0), "p1"), Applied::Duplicate));
        assert_eq!(t.applied, 1);
        assert_eq!(t, before, "a duplicate must change nothing");
    }

    #[test]
    fn newer_reading_updates_and_counts() {
        let mut t = Twin::new(VIN, 3);
        t.apply(&soc(1000, 50.0), "p1");
        t.apply(&soc(2000, 49.0), "p2");

        assert_eq!(t.applied, 2);
        assert_eq!(t.last_created_ms, 2000);
        assert_eq!(t.soc, Some(49.0));
        assert_eq!(t.updated_by, "p2");
        assert_eq!(t.partition, 3);
        assert_eq!(t.vin, VIN);
    }

    #[test]
    fn missing_fields_keep_previous_values() {
        let mut t = Twin::new(VIN, 0);
        let full = Reading {
            soc: Some(50.0),
            speed: Some(80.0),
            temp_max: Some(35.0),
            lat: Some(37.4),
            lon: Some(-122.1),
            odometer: Some(1000.0),
            charge_state: Some("DetailedChargeStateDisconnected".into()),
            ..reading(1000)
        };
        t.apply(&full, "p1");
        t.apply(&soc(2000, 49.0), "p1");

        assert_eq!(t.soc, Some(49.0));
        assert_eq!(t.speed, Some(80.0));
        assert_eq!(t.temp_max, Some(35.0));
        assert_eq!(t.lat, Some(37.4));
        assert_eq!(t.lon, Some(-122.1));
        assert_eq!(t.odometer, Some(1000.0));
        assert_eq!(t.charge_state.as_deref(), Some("DetailedChargeStateDisconnected"));
    }

    #[test]
    fn overheat_raises_on_third_consecutive() {
        let mut t = Twin::new(VIN, 0);
        assert!(alerts(t.apply(&temp(1000, 60.0), "p1")).is_empty());
        assert!(alerts(t.apply(&temp(2000, 61.0), "p1")).is_empty());

        let raised = alerts(t.apply(&temp(3000, 60.0), "p1"));
        assert_eq!(raised.len(), 1);
        assert_eq!(raised[0].rule, "overheat");
        assert_eq!(raised[0].value, 60.0);
        assert_eq!(raised[0].vin, VIN);
        assert_eq!(raised[0].created_ms, 3000);
        assert_eq!(raised[0].id, "SIM00000000000001:overheat:3000");
        assert!(t.overheat_active);
    }

    #[test]
    fn overheat_streak_resets_below_60() {
        let mut t = Twin::new(VIN, 0);
        for (i, v) in [61.0, 61.0, 59.0, 61.0, 61.0].iter().enumerate() {
            let raised = alerts(t.apply(&temp(1000 * (i as i64 + 1), *v), "p1"));
            assert!(raised.is_empty(), "reading {i} ({v}) must not raise");
        }
        assert_eq!(alerts(t.apply(&temp(6000, 61.0), "p1")).len(), 1);
    }

    #[test]
    fn overheat_does_not_repeat_while_active() {
        let mut t = Twin::new(VIN, 0);
        for i in 1..=3 {
            t.apply(&temp(i * 1000, 65.0), "p1");
        }
        assert!(t.overheat_active);
        for i in 4..=8 {
            assert!(alerts(t.apply(&temp(i * 1000, 65.0), "p1")).is_empty());
        }
    }

    #[test]
    fn overheat_clears_below_55_then_can_raise_again() {
        let mut t = Twin::new(VIN, 0);
        for i in 1..=3 {
            t.apply(&temp(i * 1000, 65.0), "p1");
        }
        t.apply(&temp(4000, 57.0), "p1");
        assert!(t.overheat_active, "57 is below the raise level but not below the clear level");
        t.apply(&temp(5000, 54.9), "p1");
        assert!(!t.overheat_active);

        assert!(alerts(t.apply(&temp(6000, 60.0), "p1")).is_empty());
        assert!(alerts(t.apply(&temp(7000, 60.0), "p1")).is_empty());
        assert_eq!(alerts(t.apply(&temp(8000, 60.0), "p1")).len(), 1);
    }

    #[test]
    fn low_battery_raises_below_10_once() {
        let mut t = Twin::new(VIN, 0);
        assert!(alerts(t.apply(&soc(1000, 10.0), "p1")).is_empty());

        let raised = alerts(t.apply(&soc(2000, 9.9), "p1"));
        assert_eq!(raised.len(), 1);
        assert_eq!(raised[0].rule, "low_battery");
        assert_eq!(raised[0].value, 9.9);
        assert_eq!(raised[0].id, "SIM00000000000001:low_battery:2000");
        assert!(t.low_battery_active);

        assert!(alerts(t.apply(&soc(3000, 5.0), "p1")).is_empty());
    }

    #[test]
    fn low_battery_clears_at_15() {
        let mut t = Twin::new(VIN, 0);
        t.apply(&soc(1000, 9.0), "p1");
        t.apply(&soc(2000, 14.9), "p1");
        assert!(t.low_battery_active);
        t.apply(&soc(3000, 15.0), "p1");
        assert!(!t.low_battery_active);
        assert_eq!(alerts(t.apply(&soc(4000, 9.0), "p1")).len(), 1);
    }

    #[test]
    fn rules_only_run_for_fields_present() {
        // A reading without a temperature must not break an overheat streak,
        // and one without a battery level must not clear a low-battery alert.
        let mut t = Twin::new(VIN, 0);
        t.apply(&temp(1000, 61.0), "p1");
        t.apply(&temp(2000, 61.0), "p1");
        t.apply(&soc(3000, 9.0), "p1");
        assert!(t.low_battery_active);
        assert_eq!(alerts(t.apply(&temp(4000, 61.0), "p1")).len(), 1);
        assert!(t.low_battery_active);
    }

    // ---- decoding a protobuf Payload into a Reading ----

    fn datum(key: pb::Field, v: pb::value::Value) -> pb::Datum {
        pb::Datum { key: key as i32, value: Some(pb::Value { value: Some(v) }) }
    }
    fn payload(data: Vec<pb::Datum>) -> pb::Payload {
        pb::Payload {
            vin: VIN.into(),
            created_at: Some(prost_types::Timestamp { seconds: 1_765_000_000, nanos: 123_000_000 }),
            data,
            is_resend: false,
        }
    }

    #[test]
    fn reading_from_payload_extracts_fields() {
        use pb::value::Value as V;
        let p = payload(vec![
            datum(pb::Field::Soc, V::DoubleValue(41.5)),
            datum(pb::Field::Location, V::LocationValue(pb::LocationValue { latitude: 37.4, longitude: -122.1 })),
            datum(pb::Field::VehicleSpeed, V::DoubleValue(52.0)),
            datum(pb::Field::ModuleTempMax, V::DoubleValue(63.1)),
            datum(pb::Field::Odometer, V::DoubleValue(1234.5)),
            datum(
                pb::Field::DetailedChargeState,
                V::DetailedChargeStateValue(pb::DetailedChargeStateValue::DetailedChargeStateCharging as i32),
            ),
        ]);
        let r = reading_from_payload(&p).expect("valid payload");
        assert_eq!(r.vin, VIN);
        assert_eq!(r.created_ms, 1_765_000_000_123);
        assert_eq!(r.soc, Some(41.5));
        assert_eq!(r.lat, Some(37.4));
        assert_eq!(r.lon, Some(-122.1));
        assert_eq!(r.speed, Some(52.0));
        assert_eq!(r.temp_max, Some(63.1));
        assert_eq!(r.odometer, Some(1234.5));
        assert_eq!(r.charge_state.as_deref(), Some("DetailedChargeStateCharging"));
    }

    #[test]
    fn reading_accepts_other_number_types_and_numeric_strings() {
        use pb::value::Value as V;
        let p = payload(vec![
            datum(pb::Field::Soc, V::StringValue("41.5".into())),
            datum(pb::Field::VehicleSpeed, V::IntValue(52)),
            datum(pb::Field::ModuleTempMax, V::FloatValue(63.5)),
            datum(pb::Field::Odometer, V::LongValue(1234)),
        ]);
        let r = reading_from_payload(&p).unwrap();
        assert_eq!(r.soc, Some(41.5));
        assert_eq!(r.speed, Some(52.0));
        assert_eq!(r.temp_max, Some(63.5));
        assert_eq!(r.odometer, Some(1234.0));

        let bad = payload(vec![datum(pb::Field::Soc, V::StringValue("abc".into()))]);
        assert_eq!(reading_from_payload(&bad).unwrap().soc, None);
    }

    #[test]
    fn reading_rejects_empty_vin_or_missing_timestamp() {
        let mut no_vin = payload(vec![]);
        no_vin.vin = String::new();
        assert!(reading_from_payload(&no_vin).is_none());

        let mut no_time = payload(vec![]);
        no_time.created_at = None;
        assert!(reading_from_payload(&no_time).is_none());
    }

    #[test]
    fn reading_rejects_impossible_timestamps() {
        // A timestamp too large to turn into milliseconds, or with a broken
        // nanosecond part, is rejected instead of wrapping into nonsense.
        let mut huge = payload(vec![]);
        huge.created_at = Some(prost_types::Timestamp { seconds: i64::MAX, nanos: 0 });
        assert!(reading_from_payload(&huge).is_none());

        let mut negative_nanos = payload(vec![]);
        negative_nanos.created_at = Some(prost_types::Timestamp { seconds: 1_765_000_000, nanos: -1 });
        assert!(reading_from_payload(&negative_nanos).is_none());

        let mut too_many_nanos = payload(vec![]);
        too_many_nanos.created_at = Some(prost_types::Timestamp { seconds: 1_765_000_000, nanos: 1_000_000_000 });
        assert!(reading_from_payload(&too_many_nanos).is_none());
    }

    #[test]
    fn twin_json_round_trips_with_exact_field_names() {
        let mut t = Twin::new(VIN, 4);
        t.apply(&Reading { soc: Some(41.5), temp_max: Some(63.1), ..reading(1000) }, "p1");

        let json = serde_json::to_string(&t).unwrap();
        // The Go API reads these exact names.
        for key in [
            "\"vin\"", "\"partition\"", "\"last_created_ms\"", "\"applied\"", "\"soc\"", "\"lat\"", "\"lon\"",
            "\"speed\"", "\"temp_max\"", "\"odometer\"", "\"charge_state\"", "\"overheat_streak\"",
            "\"overheat_active\"", "\"low_battery_active\"", "\"updated_by\"",
        ] {
            assert!(json.contains(key), "twin JSON is missing {key}: {json}");
        }
        let back: Twin = serde_json::from_str(&json).unwrap();
        assert_eq!(back, t);
    }

    #[test]
    fn mix_id_matches_the_go_simulator() {
        // The same values are asserted in go/internal/wire/wire_test.go.
        assert_eq!(mix_id(1_765_000_000_123), 1_026_581_148_974_659_153);
        assert_eq!(mix_id(1), 10_451_216_379_200_822_465);
    }

    #[test]
    fn applied_sum_fingerprints_exactly_the_applied_events() {
        let mut t = Twin::new(VIN, 0);
        for ms in [1000, 2000, 3000] {
            t.apply(&soc(ms, 50.0), "p1");
        }
        assert_eq!(t.applied_sum, 7_533_360_924_822_610_291);

        // A duplicate changes neither the count nor the fingerprint.
        t.apply(&soc(2000, 50.0), "p1");
        assert_eq!(t.applied, 3);
        assert_eq!(t.applied_sum, 7_533_360_924_822_610_291);
    }

    #[test]
    fn applied_sum_is_in_the_json_and_optional_when_reading() {
        let mut t = Twin::new(VIN, 0);
        t.apply(&soc(1000, 50.0), "p1");
        let json = serde_json::to_string(&t).unwrap();
        assert!(json.contains("\"applied_sum\""), "{json}");

        // A twin written before the fingerprint existed still loads.
        let old = json.replace(&format!("\"applied_sum\":{},", t.applied_sum), "");
        assert!(!old.contains("applied_sum"), "test setup: field was not removed from {old}");
        let back: Twin = serde_json::from_str(&old).unwrap();
        assert_eq!(back.applied_sum, 0);
    }

    #[test]
    fn alert_json_has_exact_field_names() {
        let mut t = Twin::new(VIN, 0);
        let a = alerts(t.apply(&soc(1000, 5.0), "p1")).remove(0);
        let json = serde_json::to_string(&a).unwrap();
        for key in ["\"id\"", "\"vin\"", "\"rule\"", "\"created_ms\"", "\"value\""] {
            assert!(json.contains(key), "alert JSON is missing {key}: {json}");
        }
    }
}
