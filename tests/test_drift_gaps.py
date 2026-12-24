"""Drift rule boundaries, table data and finding storage, driven without the bridge."""

import asyncio
import contextlib
import json
import logging
from pathlib import Path

import pytest

from bms_flux.drift.divergence import Divergence
from bms_flux.drift.findings import Finding, FindingStore
from bms_flux.drift.full_charge import FullCharge
from bms_flux.drift.rested_ocv import RestedOCV
from bms_flux.identity import PackIdentity
from bms_flux.readings import Reading, ReadingStream
from bms_flux.settings import DriftDivergence, DriftFullCharge, DriftRestedOCV, OCVPoint, Pack
from tests.helpers import MemoryMQTT

DIVERGENCE = "bms_flux/bank/drift_divergence"
HOUR = 3600

# The proposed default from the issue #10 research, restated so that a slip in
# the product table cannot go unnoticed.
RESEARCHED_OCV = [
    (2.790, 1), (2.915, 2), (2.995, 3), (3.100, 5), (3.165, 7), (3.193, 8), (3.209, 10),
    (3.215, 12), (3.226, 15), (3.237, 17), (3.251, 20), (3.269, 25), (3.283, 30), (3.303, 40),
    (3.307, 50), (3.310, 60), (3.325, 70), (3.346, 80), (3.352, 90), (3.361, 94), (3.366, 95),
    (3.374, 96), (3.386, 97), (3.410, 98), (3.455, 99), (3.490, 100),
]  # fmt: skip


def divergence() -> tuple[Divergence, MemoryMQTT]:
    sink = MemoryMQTT()
    settings = DriftDivergence(spread_on_pts=5, spread_off_pts=3, hold_min=1)
    return Divergence(settings, sink), sink


def finding() -> Finding:
    return Finding(
        active=True,
        anchor_soc=10.0,
        reported_soc=30.0,
        gap=20.0,
        detected_at=1.0,
        thresholds={"gap_pts": 10.0},
    )


def store(path: Path) -> tuple[FindingStore, MemoryMQTT, PackIdentity]:
    sink, identity = MemoryMQTT(), PackIdentity([Pack(address=1, serial="PACK")], 10)
    return FindingStore(path, sink, identity), sink, identity


def pia(ts: float, *, avg: float, soc: float) -> Reading:
    return Reading(
        address=1,
        ts=ts,
        block="PIA",
        fields={
            "avg_cell_voltage": avg,
            "current": 0.0,
            "full_capacity": 280.0,
            "reported_soc": soc,
            "min_temperature": 25.0,
        },
        serial="PACK",
    )


async def feed(rule: FullCharge | RestedOCV, *readings: Reading) -> None:
    stream = ReadingStream()
    for reading in readings:
        stream.put_nowait(reading)
    task = asyncio.create_task(rule.consume(stream))
    try:
        async with asyncio.timeout(5):
            await stream.join()
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def published(sink: MemoryMQTT, rule: str) -> list[dict[str, object]]:
    return [payload for topic, payload, _ in sink.messages if topic == f"bms_flux/PACK/{rule}"]


async def test_divergence_starts_inactive_and_is_retained() -> None:
    rule, sink = divergence()
    await rule.publish()
    assert sink.messages == [
        (DIVERGENCE, {"active": False, "spread": 0.0, "hold_start": None}, True)
    ]


async def test_quiet_divergence_publishes_nothing() -> None:
    rule, sink = divergence()
    await rule.evaluate(False, 0.0, 0)
    await rule.evaluate(True, 1.0, 5)
    await rule.evaluate(False, 1.0, 10)
    assert sink.messages == []


async def test_divergence_needs_a_spread_strictly_above_the_on_threshold() -> None:
    rule, sink = divergence()
    await rule.evaluate(True, 5.0, 0)
    await rule.evaluate(True, 5.0, 60)
    assert sink.messages == []


async def test_dip_restarts_the_divergence_hold() -> None:
    rule, sink = divergence()
    await rule.evaluate(True, 6.0, 0)
    await rule.evaluate(True, 5.0, 30)
    assert sink.messages[-1][1]["hold_start"] is None
    await rule.evaluate(True, 6.0, 40)
    await rule.evaluate(True, 6.0, 99)
    assert sink.messages[-1][1] == {"active": False, "spread": 6.0, "hold_start": 40}
    await rule.evaluate(True, 6.0, 100)
    assert sink.messages[-1][1]["active"] is True


async def test_rise_to_the_off_threshold_restarts_the_clear_hold() -> None:
    rule, sink = divergence()
    await rule.evaluate(True, 6.0, 0)
    await rule.evaluate(True, 6.0, 60)
    before = len(sink.messages)
    # Exactly at the off threshold is not below it, so no clear hold starts.
    await rule.evaluate(True, 3.0, 70)
    assert len(sink.messages) == before
    await rule.evaluate(True, 2.0, 80)
    await rule.evaluate(True, 3.0, 110)
    await rule.evaluate(True, 2.0, 120)
    await rule.evaluate(True, 2.0, 179)
    assert sink.messages[-1][1]["active"] is True
    await rule.evaluate(True, 2.0, 180)
    assert sink.messages[-1][1]["active"] is False


async def test_finding_is_retained_and_saved_under_a_new_nested_state_dir(tmp_path: Path) -> None:
    state_dir = tmp_path / "new" / "state"
    findings, sink, _ = store(state_dir)
    await findings.set("rule", "PACK", finding())
    assert sink.messages == [("bms_flux/PACK/rule", finding(), True)]
    restored, sink, _ = store(state_dir)
    restored.load()
    await restored.publish("rule", "PACK")
    assert sink.messages == [("bms_flux/PACK/rule", finding(), True)]


async def test_non_numeric_saved_threshold_is_corrupt(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    saved = {"rule": {"PACK": {**finding(), "thresholds": {"gap_pts": "ten"}}}}
    (tmp_path / "findings.json").write_text(json.dumps(saved))
    findings, sink, _ = store(tmp_path)
    findings.load()
    await findings.publish("rule", "PACK")
    assert published(sink, "rule") == [{"active": False}]
    assert "state unreadable or corrupt" in caplog.text


@pytest.mark.parametrize("gap,active", [(59, True), (60, False)])
async def test_silence_of_exactly_the_limit_restarts_the_full_charge_hold(
    tmp_path: Path, gap: int, active: bool
) -> None:
    findings, sink, identity = store(tmp_path)
    rule = FullCharge(DriftFullCharge(hold_min=1), findings, identity, silent_after_s=60)
    await feed(rule, *(pia(ts, avg=3.5, soc=50.0) for ts in (0, gap, gap + 1)))
    assert bool(published(sink, "drift_full_charge")) is active


@pytest.mark.parametrize("gap,active", [(HOUR - 1, True), (HOUR, False)])
async def test_silence_of_exactly_the_limit_restarts_the_rest(
    tmp_path: Path, gap: int, active: bool
) -> None:
    findings, sink, identity = store(tmp_path)
    rule = RestedOCV(DriftRestedOCV(rest_h=1), findings, identity, HOUR, [])
    await feed(rule, *(pia(ts, avg=3.0, soc=50.0) for ts in (0, gap, gap + 1)))
    assert bool(published(sink, "drift_rested_ocv")) is active


async def rested_anchor(
    path: Path, voltage: float, threshold: float, table: list[OCVPoint]
) -> object:
    """Return the anchor SoC of one full rest, or None when the window rejects it."""
    findings, sink, identity = store(path)
    settings = DriftRestedOCV(rest_h=1, ocv_soc_below_pct=threshold, gap_pts=0)
    rule = RestedOCV(settings, findings, identity, 2 * HOUR, table)
    # No table holds -50 %, so every accepted anchor disagrees and is published.
    await feed(rule, *(pia(ts, avg=voltage, soc=-50.0) for ts in (0, HOUR)))
    states = published(sink, "drift_rested_ocv")
    return states[-1]["anchor_soc"] if states else None


async def test_default_ocv_table_matches_the_research(tmp_path: Path) -> None:
    for voltage, soc in RESEARCHED_OCV[:-1]:
        anchor = await rested_anchor(tmp_path, voltage, 100, [])
        assert anchor == pytest.approx(soc), voltage
    # 100 % is never below the largest threshold, so check it halfway from 99 %.
    assert await rested_anchor(tmp_path, 3.4725, 100, []) == pytest.approx(99.5)


async def test_voltage_above_a_partial_table_uses_its_last_point(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    table = [OCVPoint(cell_v=v, soc_pct=s) for v, s in [(3.0, 0), (3.2, 40), (3.4, 90)]]
    with caplog.at_level(logging.ERROR):
        assert await rested_anchor(tmp_path, 3.5, 95, table) == 90.0
    assert not caplog.records
