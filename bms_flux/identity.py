"""Attach owner-mapped pack serials and gate readings on fingerprint and freshness.

Fingerprints are high-water counters within this process run, and a change takes
effect only once two consecutive CRC-valid PIA frames for that serial agree, so a
single corrupt frame that passes CRC can neither move the mark nor latch. Other
blocks in between do not count. A serial's first PIA is its confirmed baseline.

A rise in either counter is held as a candidate; the next PIA promotes it to the
confirmed mark if it is not below the candidate, or replaces it otherwise. A PIA
with either counter below the confirmed mark is a pending fall: it is not published,
and the serial's PIB/PIC are held back meanwhile, because a real address swap may be
supplying them. If the next PIA does not fall, the pending fall is discarded. If it
also falls, fingerprint_mismatch latches until restart, even if later counters rise.
The decisions do not define a reset or persistent baseline; restart establishes a
new baseline, so the owner must verify the address-to-serial map before restarting.
This guard detects counter regressions, not every possible address swap.
"""

from typing import Literal

from bms_flux.readings import DecodedBlock, Reading
from bms_flux.settings import Pack

LinkState = Literal["ok", "silent", "fingerprint_mismatch"]
Fingerprint = tuple[float, float]


def _below(fingerprint: Fingerprint, mark: Fingerprint) -> bool:
    return any(a < b for a, b in zip(fingerprint, mark, strict=True))


class PackIdentity:
    def __init__(self, packs: list[Pack], silent_after_s: int) -> None:
        self.serials = {pack.address: pack.serial for pack in packs}
        self.links: dict[str, LinkState] = {pack.serial: "silent" for pack in packs}
        self._silent_after_s = silent_after_s
        self._blocks: dict[str, dict[str, Reading]] = {pack.serial: {} for pack in packs}
        self._confirmed: dict[str, Fingerprint] = {}
        self._candidates: dict[str, Fingerprint] = {}
        self._falling: set[str] = set()
        self.last_seen: dict[str, float | None] = {pack.serial: None for pack in packs}

    def readings(self, serial: str) -> tuple[Reading, ...]:
        """Return the latest accepted blocks, including those of a silent pack."""
        return tuple(self._blocks[serial].values())

    def next_expiry(self, now: float) -> float:
        return min(
            (
                reading.ts + self._silent_after_s
                for serial, blocks in self._blocks.items()
                if self.links[serial] == "ok"
                for reading in blocks.values()
            ),
            default=now + self._silent_after_s,
        )

    def expire(self, now: float) -> None:
        for serial, blocks in self._blocks.items():
            if self.links[serial] == "ok" and any(
                now - reading.ts >= self._silent_after_s for reading in blocks.values()
            ):
                self.links[serial] = "silent"

    def accept(self, block: DecodedBlock, now: float) -> list[Reading]:
        self.expire(now)
        serial = self.serials.get(block.address)
        if serial is None or self.links[serial] == "fingerprint_mismatch":
            return []
        if block.block == "PIA":
            cycles = block.fields["cycles"]
            discharge = block.fields["lifetime_discharge"]
            assert isinstance(cycles, (int, float)) and isinstance(discharge, (int, float))
            if not self._judge(serial, (float(cycles), float(discharge))):
                return []
        elif serial in self._falling:
            return []
        reading = Reading(block.address, block.ts, block.block, block.fields, serial)
        blocks = self._blocks[serial]
        blocks[block.block] = reading
        self.last_seen[serial] = reading.ts
        if self.links[serial] == "ok":
            return [reading]
        if all(
            name in blocks and now - blocks[name].ts < self._silent_after_s
            for name in ("PIA", "PIB", "PIC")
        ):
            self.links[serial] = "ok"
            return [blocks[name] for name in ("PIA", "PIB", "PIC")]
        return []

    def _judge(self, serial: str, fingerprint: Fingerprint) -> bool:
        """Update the fingerprint guard for one PIA; return whether to accept it."""
        confirmed = self._confirmed.get(serial)
        if confirmed is None:
            self._confirmed[serial] = fingerprint
            return True
        candidate = self._candidates.pop(serial, None)
        falling = serial in self._falling
        self._falling.discard(serial)
        if _below(fingerprint, confirmed):
            if falling:
                self.links[serial] = "fingerprint_mismatch"
                self._blocks[serial].clear()
            else:
                self._falling.add(serial)
            return False
        if candidate is not None and not _below(fingerprint, candidate):
            confirmed = self._confirmed[serial] = candidate
        if fingerprint != confirmed:
            self._candidates[serial] = fingerprint
        return True
