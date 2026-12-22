# Changelog

## 0.1.5

- `Bus problem` now means that readings are being missed. It comes on when no valid frame arrives for 60 seconds, or when any configured pack's PIA, PIB or PIC block is missing for more than 5 seconds, and it stays on until 60 seconds after the gap closes. Before, it compared CRC errors with good frames, so noise between frames turned it on although no reading was lost.
- A configured pack that is switched off now keeps `Bus problem` on.
- `CRC errors` is counted as before. It includes noise between frames, so a rising count alone is not a fault.

## 0.1.4

- The current and the maximum and minimum cell voltage sensors now set `force_update`, as Reported SoC does. Home Assistant records every report even when the value is unchanged, so an automation that checks `last_reported` no longer sees a steadily charging pack as stale.

## 0.1.3

- The Reported SoC sensor now sets `force_update`, so Home Assistant records every report even when the value is unchanged. ha-spark 0.51.0 judges a pack's freshness from that report time; without it a resting pack looks stale.

## 0.1.2

- Alarm and Protection now list their active flags as attributes, and a new Warnings sensor per pack names them in one line (protections first, per-cell flags folded by kind), or `none`.
- Fixed false alarms while packs balance. PIC byte 16 is the equalization state (TB12), not TB08. Balancing was showing up as "low SoC alarm" and "under SoC protection". The byte now decodes as `equalization_module_open`, `static_equalization`, `static_equalization_timeout` and `equalization_temperature_limit`.
- README links the Seplos V3 protocol sources.

## 0.1.1

- A missing drift finding file on start is now logged at info ("No saved findings yet") instead of warning as if saved state were corrupt. Unreadable or corrupt state still warns.

## 0.1.0

Initial add-on release for bms-flux V1.
- Passive RS485 listener for Seplos V3 Modbus RTU at 19200 8N1.
- MQTT discovery for one Home Assistant device per mapped pack.
- Drift rules: divergence, full-charge anchor and rested-OCV anchor.
- Full-rate stream over MQTT and a token-gated local read-only API on port 8765.
