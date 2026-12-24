"""Bank cadence, bus health, discovery and cleanup gaps through the byte-chunk bridge seam."""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from bms_flux.bridge import Bridge
from bms_flux.protocol.seplos_v3 import SeplosV3Decoder
from bms_flux.settings import DriftDivergence, Pack
from tests.helpers import FakeTransport, ManualClock, MemoryMQTT, settle
from tests.test_bank import full_set, values

BUS_STATE = "bms_flux/bus/state"
BANK_STATE = "bms_flux/bank/state"
BANK_AVAILABILITY = "bms_flux/bank/availability"
BRIDGE_CONFIG = "homeassistant/device/bms_flux_bridge/config"
DIVERGENCE = "bms_flux/bank/drift_divergence"


class TimedMQTT(MemoryMQTT):
    """Records each publish together with the clock time it went out."""

    def __init__(self, clock: ManualClock) -> None:
        super().__init__()
        self._clock = clock
        self.timed: list[tuple[float, str, str]] = []

    async def publish(
        self, topic: str, payload: str, *, retain: bool = False, qos: int = 0
    ) -> None:
        self.timed.append((self._clock.now(), topic, payload))
        await super().publish(topic, payload, retain=retain, qos=qos)


class StallingOnlineSink(MemoryMQTT):
    """A sink whose bank "online" publish stalls for 11 s without waking sleepers."""

    def __init__(self, clock: ManualClock) -> None:
        super().__init__()
        self._clock = clock

    async def publish(
        self, topic: str, payload: str, *, retain: bool = False, qos: int = 0
    ) -> None:
        if topic == BANK_AVAILABILITY and payload == "online":
            self._clock.time += 11
        await super().publish(topic, payload, retain=retain, qos=qos)


def bus_states(sink: TimedMQTT) -> list[tuple[float, dict[str, Any]]]:
    return [
        (when, json.loads(payload)) for when, topic, payload in sink.timed if topic == BUS_STATE
    ]


@contextlib.asynccontextmanager
async def running_bridge(bridge: Bridge) -> AsyncIterator[None]:
    task = asyncio.create_task(bridge.run())
    try:
        await settle()
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_cleanup_clears_only_unconfigured_bms_flux_discovery() -> None:
    """Clearing must not delete another integration's retained device, or its entities vanish."""
    transport, clock = FakeTransport(), ManualClock()
    sink = MemoryMQTT()
    sink.retained = [
        ("homeassistant/device/zigbee2mqtt_0x00158d0001/config", "{}"),
        ("homeassistant/device/bms_flux_OLD/config", "{}"),
    ]
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        assert ("homeassistant/device/bms_flux_OLD/config", "", True) in sink.messages
        assert not [m for m in sink.messages if m[0].startswith("homeassistant/device/zigbee")]


@pytest.mark.asyncio
async def test_bridge_discovery_describes_bus_health_components() -> None:
    """Bus flags must show ON/OFF and counters need the right units, or HA misreads them."""
    transport, clock = FakeTransport(), ManualClock()
    sink = MemoryMQTT()
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        retained = [retain for topic, _, retain in sink.messages if topic == BRIDGE_CONFIG]
        assert retained[-1] is True
        components = values(sink, BRIDGE_CONFIG)[-1]["components"]
        for flag in ("master_pack_seen", "bus_problem"):
            assert components[flag]["value_template"] == (
                "{{ 'ON' if value_json." + flag + " else 'OFF' }}"
            )
            assert "unit_of_measurement" not in components[flag]
            assert "state_class" not in components[flag]
        for counter in ("frames_per_second", "crc_errors"):
            assert components[counter]["value_template"] == "{{ value_json." + counter + " }}"
        assert components["frames_per_second"]["unit_of_measurement"] == "frames/s"
        assert components["frames_per_second"]["state_class"] == "measurement"
        assert components["crc_errors"]["state_class"] == "total_increasing"
        assert "unit_of_measurement" not in components["crc_errors"]


@pytest.mark.asyncio
async def test_first_bus_state_before_any_frame_reports_zero_crc_errors() -> None:
    """Before any bus traffic the CRC error count must be 0, not a phantom error."""
    transport, clock = FakeTransport(), ManualClock()
    sink = MemoryMQTT()
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        clock.advance(1)
        await settle()
        states = values(sink, BUS_STATE)
        assert states
        assert states[0]["crc_errors"] == 0


@pytest.mark.asyncio
async def test_bank_snapshot_publishes_on_each_ten_second_deadline() -> None:
    """Energy dashboards should get one bank snapshot per 10 s, not a burst or a missed beat."""
    transport, clock = FakeTransport(), ManualClock()
    sink = MemoryMQTT()
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        transport.chunks.put_nowait(full_set())
        await settle()
        counts: dict[int, int] = {}
        for second in range(1, 21):
            clock.advance(1)
            transport.chunks.put_nowait(full_set())
            await settle()
            counts[second] = len(values(sink, BANK_STATE))
        assert counts[9] == 1
        assert counts[10] == 2
        assert counts[19] == 2
        assert counts[20] == 3


@pytest.mark.asyncio
async def test_bus_health_repeats_exactly_ten_seconds_after_last_flip() -> None:
    """With nothing flipping, bus health must still refresh on the interval, not a tick late."""
    transport, clock = FakeTransport(), ManualClock()
    sink = TimedMQTT(clock)
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        for _ in range(60):
            clock.advance(1)
            transport.chunks.put_nowait(full_set())
            await settle()
    health = bus_states(sink)
    last_flip: float | None = None
    previous: tuple[object, ...] | None = None
    for when, payload in health:
        key = (payload["bus"], payload["bus_problem"], payload["master_pack_seen"])
        if key != previous:
            last_flip = when
        previous = key
    assert last_flip is not None
    later = [when for when, _ in health if when > last_flip]
    assert later, "no periodic bus publication after the last flip"
    assert later[0] == last_flip + 10


@pytest.mark.asyncio
async def test_bus_gap_of_exactly_five_seconds_is_not_a_problem() -> None:
    """A gap of exactly the limit must not raise bus_problem and alert the user."""
    transport, clock = FakeTransport(), ManualClock()
    sink = TimedMQTT(clock)
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        for _ in range(5):
            clock.advance(1)
            transport.chunks.put_nowait(full_set())
            await settle()
        for _ in range(4):
            clock.advance(1)
            await settle()
        for _ in range(10):
            clock.advance(1)
            transport.chunks.put_nowait(full_set())
            await settle()
    health = bus_states(sink)
    before = [p["bus_problem"] for when, p in health if when <= 5]
    assert before
    assert before[-1] is False
    assert any(when >= 10 for when, _ in health)
    assert all(p["bus_problem"] is False for when, p in health if when >= 5)


@pytest.mark.asyncio
async def test_master_pack_seen_ignores_responses_from_other_packs() -> None:
    """A non-master pack must not switch the master flag ON and mislead the user."""
    transport, clock = FakeTransport(), ManualClock()
    sink = TimedMQTT(clock)
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    bridge = Bridge(transport, SeplosV3Decoder(), sink, packs, clock)
    async with running_bridge(bridge):
        for _ in range(5):
            clock.advance(1)
            transport.chunks.put_nowait(full_set(2))
            await settle()
    health = bus_states(sink)
    assert health
    assert all(p["master_pack_seen"] is False for _, p in health)


@pytest.mark.asyncio
async def test_master_pack_seen_holds_for_sixty_seconds_late_in_the_clock() -> None:
    """Master presence must clear 60 s after the last master frame, even deep into a long run."""
    transport, clock = FakeTransport(), ManualClock()
    clock.time = 100_000.0
    sink = TimedMQTT(clock)
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        clock.advance(1)
        transport.chunks.put_nowait(full_set())
        await settle()
        for _ in range(60):
            clock.advance(1)
            await settle()
    health = bus_states(sink)
    # The publish at the feed's own second can run before the frame is processed.
    settled = [(when, p) for when, p in health if when >= 100_002.0]
    assert settled[0][1]["master_pack_seen"] is True
    falses = [when for when, p in settled if p["master_pack_seen"] is False]
    assert falses
    assert falses[0] == 100_061.0
    assert all(p["master_pack_seen"] is True for when, p in settled if when < 100_061.0)


@pytest.mark.asyncio
async def test_stalled_online_publish_never_leaves_a_stale_online() -> None:
    """A stalled online publish must not leave the bank reported online after its packs expired."""
    transport, clock = FakeTransport(), ManualClock()
    sink = StallingOnlineSink(clock)
    bridge = Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock)
    async with running_bridge(bridge):
        transport.chunks.put_nowait(full_set())
        await settle()
        assert values(sink, BANK_AVAILABILITY)[-1] == "offline"
        assert not values(sink, BANK_STATE)


@pytest.mark.asyncio
async def test_divergence_spread_is_zero_once_no_pack_reports(tmp_path: Path) -> None:
    """With every pack silent, divergence must not report a stale spread or a running hold."""
    transport, clock = FakeTransport(), ManualClock()
    sink = MemoryMQTT()
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    bridge = Bridge(
        transport,
        SeplosV3Decoder(),
        sink,
        packs,
        clock,
        drift_divergence=DriftDivergence(
            enabled=True, spread_on_pts=5, spread_off_pts=3, hold_min=1
        ),
        state_dir=tmp_path,
    )
    async with running_bridge(bridge):
        for _ in range(4):
            clock.advance(1)
            transport.chunks.put_nowait(full_set(1, soc=700) + full_set(2, soc=500))
            await settle()
        for _ in range(20):
            clock.advance(1)
            await settle()
    final = values(sink, DIVERGENCE)[-1]
    assert final["spread"] == 0.0
    assert final["hold_start"] is None
