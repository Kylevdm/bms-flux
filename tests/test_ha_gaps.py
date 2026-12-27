"""Pack discovery, sleep timing and stalled-link gaps in the Home Assistant publisher."""

import asyncio
import contextlib
from typing import Any

import pytest

from bms_flux.ha import SnapshotPublisher
from bms_flux.identity import PackIdentity
from bms_flux.readings import DecodedBlock
from bms_flux.settings import Pack
from tests.helpers import ManualClock, MemoryMQTT, settle

SILENT_AFTER_S = 120

SENSORS: dict[str, tuple[str | None, str | None]] = {
    "voltage": ("V", "voltage"),
    "current": ("A", "current"),
    "reported_soc": ("%", "battery"),
    "power": ("W", "power"),
    "soh": ("%", None),
    "remaining_capacity": ("Ah", None),
    "full_capacity": ("Ah", None),
    "cycles": (None, None),
    "lifetime_discharge": ("Ah", None),
    "avg_cell_voltage": ("V", "voltage"),
    "max_cell_voltage": ("V", "voltage"),
    "min_cell_voltage": ("V", "voltage"),
    "cell_delta": ("mV", "voltage"),
    "max_temperature": ("°C", "temperature"),
    "min_temperature": ("°C", "temperature"),
    "ambient_temperature": ("°C", "temperature"),
    "mosfet_temperature": ("°C", "temperature"),
    "suggested_charge_current": ("A", "current"),
    "suggested_discharge_current": ("A", "current"),
    "precharge": ("%", None),
    **{f"cell_{i}_voltage": ("V", "voltage") for i in range(1, 17)},
    **{f"cell_{i}_temperature": ("°C", "temperature") for i in range(1, 5)},
}


class SleepClock(ManualClock):
    """Records how long each sleep was asked to last."""

    def __init__(self) -> None:
        super().__init__()
        self.sleeps: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        await super().sleep(seconds)


def publisher(
    sink: MemoryMQTT, clock: ManualClock, *serials: str
) -> tuple[SnapshotPublisher, PackIdentity]:
    packs = [Pack(address=i, serial=serial) for i, serial in enumerate(serials, 1)]
    identity = PackIdentity(packs, SILENT_AFTER_S)
    return SnapshotPublisher(sink, packs, clock, identity, asyncio.Lock()), identity


def report(identity: PackIdentity, address: int, now: float) -> None:
    """Feed one complete set of blocks, which brings the pack's link to ok."""
    for name in ("PIA", "PIB", "PIC"):
        fields: dict[str, Any] = {"cycles": 1, "lifetime_discharge": 1.0} if name == "PIA" else {}
        identity.accept(DecodedBlock(address, now, name, fields), now)


@pytest.mark.asyncio
async def test_discovery_lists_exactly_the_packs_measurements_with_units_and_classes() -> None:
    sink = MemoryMQTT()
    await publisher(sink, ManualClock(), "PACK")[0].discover()

    components = sink.messages[0][1]["components"]
    measured = {name: c for name, c in components.items() if "state_class" in c}
    assert {
        name: (c.get("unit_of_measurement"), c.get("device_class")) for name, c in measured.items()
    } == SENSORS
    assert {name for name, c in components.items() if c["platform"] == "binary_sensor"} == {
        "balancing_active",
        "charge_fet",
        "discharge_fet",
        "current_limit_fet",
        "alarm",
        "protection",
        *(f"cell_{i}_balancing" for i in range(1, 17)),
    }


@pytest.mark.asyncio
async def test_only_cell_voltages_ask_for_three_decimals() -> None:
    sink = MemoryMQTT()
    await publisher(sink, ManualClock(), "PACK")[0].discover()

    components = sink.messages[0][1]["components"]
    precise = {name for name, c in components.items() if "suggested_display_precision" in c}
    assert precise == {
        "avg_cell_voltage",
        "max_cell_voltage",
        "min_cell_voltage",
        *(f"cell_{i}_voltage" for i in range(1, 17)),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("serials", [("PACK",), ()], ids=["silent pack", "no packs"])
async def test_the_snapshot_loop_sleeps_a_full_interval_with_nothing_to_publish(
    serials: tuple[str, ...],
) -> None:
    """A shorter sleep here would spin the process for as long as a pack stays silent."""
    sink, clock = MemoryMQTT(), SleepClock()
    task = asyncio.create_task(publisher(sink, clock, *serials)[0].publish_snapshots())
    try:
        await settle()
        for _ in range(2):
            clock.advance(10)
            await settle()
        assert clock.sleeps == [10, 10, 10]
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_an_overdue_snapshot_does_not_wait() -> None:
    sink, clock = MemoryMQTT(), SleepClock()
    snapshots, _ = publisher(sink, clock, "PACK")
    clock.advance(15)
    task = asyncio.create_task(snapshots.publish_snapshots())
    try:
        await settle()
        assert clock.sleeps == [0]
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


class StallingSink(MemoryMQTT):
    """The second pack's link publish takes longer than a pack may stay silent."""

    def __init__(self, clock: ManualClock) -> None:
        super().__init__()
        self._clock = clock

    async def publish(
        self, topic: str, payload: str, *, retain: bool = False, qos: int = 0
    ) -> None:
        if topic == "bms_flux/TWO/link" and payload == "ok":
            self._clock.advance(SILENT_AFTER_S)
        await super().publish(topic, payload, retain=retain, qos=qos)


@pytest.mark.asyncio
async def test_a_stalled_publish_leaves_no_pack_marked_ok_after_it_went_silent() -> None:
    clock = ManualClock()
    sink = StallingSink(clock)
    snapshots, identity = publisher(sink, clock, "ONE", "TWO")
    report(identity, 1, 0)
    report(identity, 2, 0)

    await snapshots.sync_links()

    for serial in ("ONE", "TWO"):
        links = [m[1] for m in sink.messages if m[0] == f"bms_flux/{serial}/link"]
        online = [m[1] for m in sink.messages if m[0] == f"bms_flux/{serial}/availability"]
        assert links == ["ok", "silent"]
        assert online == ["online", "offline"]
