# Notice for `vehicle_data.proto`

`vehicle_data.proto` in this folder is an unmodified copy of
`protos/vehicle_data.proto` from Tesla's open-source Fleet Telemetry server.

- Source: https://github.com/teslamotors/fleet-telemetry
- Version: tag `v0.10.2`
- License: Apache License 2.0. The full text is in `LICENSE-fleet-telemetry` in this folder.
- Copyright: the fleet-telemetry authors

Pitwall is an independent project. It is not affiliated with, endorsed by,
or tested against Tesla's systems. It reuses this public schema so that its
processor reads the same record format that the Fleet Telemetry server writes
to Kafka.
