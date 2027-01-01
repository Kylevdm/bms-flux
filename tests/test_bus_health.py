"""Rolling bus health is observable without giving corrupt bytes to packs."""

import asyncio
import json
import random
import struct
from pathlib import Path

import pytest

from bms_flux.bank import BLOCKS, BankPublisher
from bms_flux.bridge import Bridge
from bms_flux.clock import SystemClock
from bms_flux.frames import Frame, FrameSplitter
from bms_flux.identity import PackIdentity
from bms_flux.protocol.seplos_v3 import SeplosV3Decoder
from bms_flux.settings import Pack
from tests.helpers import FakeTransport, ManualClock, MemoryMQTT, block, settle
from tests.test_bank import full_set, values

RAW_FIXTURE = Path("probe/fixtures/sniff-19200.raw.jsonl")
FRAME_ORACLE = Path("probe/fixtures/sniff-19200.frames.jsonl")


async def settle_deep() -> None:
    # Large batches must pass through both reading queues before the next chunk.
    for _ in range(10000):
        await asyncio.sleep(0)


def pia(cycles: int = 100, discharge: int = 50, address: int = 1) -> bytes:
    registers = [5200, 100, 20000, 28000, discharge, 700, 980, cycles] + [0] * 10
    return block(4, struct.pack(">18H", *registers), address)


def corrupt_full_set(address: int = 1) -> bytes:
    """A full polling round whose every frame fails its CRC check."""
    corrupt = bytearray(full_set(address))
    corrupt[3] ^= 0xFF
    corrupt[41 + 3] ^= 0xFF
    corrupt[41 + 57 + 3] ^= 0xFF
    return bytes(corrupt)


def _raw_chunks() -> list[bytes]:
    return [bytes.fromhex(json.loads(line)["hex"]) for line in RAW_FIXTURE.read_text().splitlines()]


def _feed(stream: bytes, sizes: list[int]) -> tuple[list[Frame], FrameSplitter]:
    """Feed a stream the way the bridge does: in chunks, never a final flush."""
    splitter = FrameSplitter()
    frames: list[Frame] = []
    offset = 0
    for size in sizes:
        frames.extend(splitter.feed(stream[offset : offset + size]))
        offset += size
    frames.extend(splitter.feed(stream[offset:]))
    return frames, splitter


def _locate(stream: bytes) -> list[tuple[int, int, Frame]]:
    """Find each valid frame's exact byte span, feeding one byte at a time."""
    splitter = FrameSplitter()
    spans: list[tuple[int, int, Frame]] = []
    for index, byte in enumerate(stream, start=1):
        for frame in splitter.feed(bytes([byte])):
            spans.append((index - len(frame.data), index, frame))
    return spans


def _noise(rng: random.Random) -> bytes:
    """Idle-line junk: an address and function code, then bytes that fail CRC."""
    if rng.random() < 0.3:
        return b""
    prefix = rng.choice((b"\x01\x03", b"\x02\x04", b"\x0a\x83", b"\x03\x04\x24", b"\x01\x01\x12"))
    return prefix + rng.randbytes(rng.randint(0, 9))


def test_between_frame_noise_costs_crc_errors_but_never_frames() -> None:
    """The recorded stream, fed twice: as recorded, and with seeded noise bytes
    inserted only between valid frames. The same frames must come out both
    times, and only the noisy pass may count CRC errors: the errors are guesses
    inside bytes that were never frames, so no readings were lost."""
    chunks = _raw_chunks()
    sizes = [len(chunk) for chunk in chunks]
    stream = b"".join(chunks)
    frames, splitter = _feed(stream, sizes)
    spans = _locate(stream)
    oracle = [json.loads(line) for line in FRAME_ORACLE.read_text().splitlines()]
    assert [frame.data for _, _, frame in spans] == [
        bytes.fromhex(record["hex"]) for record in oracle
    ]
    assert [frame.kind for _, _, frame in spans] == [record["kind"] for record in oracle]

    rng = random.Random(45)
    noisy = bytearray()
    position = 0
    for start, end, _ in spans:
        noisy += _noise(rng)
        noisy += stream[position:start]
        # Junk immediately before a frame must not hide the frame behind it.
        noisy += _noise(rng)
        noisy += stream[start:end]
        position = end
    noisy += stream[position:] + _noise(rng)

    noisy_frames, noisy_splitter = _feed(bytes(noisy), sizes)
    assert noisy_frames == frames
    assert noisy_splitter.crc_errors > splitter.crc_errors


@pytest.mark.asyncio
async def test_bus_health_crc_count_window_and_pack_isolation() -> None:
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock).run()
    )
    try:
        await settle_deep()
        config = values(sink, "homeassistant/device/bms_flux_bridge/config")[-1]
        assert config["components"]["bus_problem"]["device_class"] == "problem"
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True
        transport.chunks.put_nowait(full_set() * 100)
        await settle_deep()
        healthy = values(sink, "bms_flux/bus/state")[-1]
        assert healthy["frames_per_second"] == 5
        assert healthy["crc_errors"] == 0
        assert healthy["master_pack_seen"] is True
        assert healthy["bus_problem"] is False
        # Corrupt one complete PIA, in separate byte chunks. Count it once, not
        # once per feed call or once for each junk byte encountered in resync.
        # Corrupt frames while valid ones still arrive are no longer a bus
        # problem on their own: crc_errors also counts noise between frames.
        corrupt = bytearray(full_set()[:41])
        corrupt[-1] ^= 1
        for _ in range(16):
            for byte in corrupt:
                transport.chunks.put_nowait(bytes([byte]))
        transport.chunks.put_nowait(b"\xff" * 50 + full_set())
        await settle_deep()
        for _ in range(11):
            transport.chunks.put_nowait(full_set())
            clock.advance(1)
            await settle_deep()
        noisy = values(sink, "bms_flux/bus/state")[-1]
        assert noisy["crc_errors"] == 16
        assert noisy["bus_problem"] is False
        assert values(sink, "bms_flux/A/link") == ["silent", "ok"]
        clock.advance(60)
        await settle_deep()
        idle = values(sink, "bms_flux/bus/state")[-1]
        assert idle["frames_per_second"] == 0
        assert idle["bus_problem"] is True
        assert idle["master_pack_seen"] is False
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_bus_health_is_not_republished_on_every_read() -> None:
    from bms_flux.bridge import Bridge
    from bms_flux.protocol.seplos_v3 import SeplosV3Decoder
    from bms_flux.settings import Pack
    from tests.helpers import FakeTransport, ManualClock, MemoryMQTT, frame, settle

    packs = [Pack(address=1, serial="A")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(Bridge(transport, SeplosV3Decoder(), sink, packs, clock).run())
    try:
        await settle()
        transport.chunks.put_nowait(frame())
        await settle()
        before = len([m for m in sink.messages if m[0] == "bms_flux/bus/state"])
        for _ in range(20):
            clock.advance(0.1)
            transport.chunks.put_nowait(frame())
            await settle()
        after = len([m for m in sink.messages if m[0] == "bms_flux/bus/state"])
        assert after - before <= 1
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_idle_noise_between_frames_leaves_bus_problem_off() -> None:
    """However many CRC errors pile up, frames that still arrive keep the bus
    healthy: a rising crc_errors count alone is not a fault."""
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock).run()
    )
    try:
        await settle()
        noise = b"\xff" * 40 + b"\x01\x03\x00\x00\x12\xb4" + b"\x0a\x83\x41"
        transport.chunks.put_nowait((full_set() + noise) * 50)
        await settle()
        health = values(sink, "bms_flux/bus/state")[-1]
        assert health["crc_errors"] > 40  # roughly one counted guess per noise burst
        assert health["frames_per_second"] > 0
        assert health["bus_problem"] is False
        assert values(sink, "bms_flux/A/link")[-1] == "ok"
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_one_block_missing_just_under_five_seconds_is_not_a_bus_problem() -> None:
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, packs, clock, snapshot_interval_s=1).run()
    )
    try:
        await settle()
        transport.chunks.put_nowait(full_set() + full_set(2))
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
        # Pack 1 answers PIB and PIC, but its PIA goes quiet for 4 s; pack 2
        # keeps arriving, so a missing block is judged against the clock, not
        # against the next frame from that block.
        pia_gap = block(4, bytes(52), 1) + block(1, bytes(18), 1) + full_set(2)
        for _ in range(3):
            transport.chunks.put_nowait(pia_gap)
            clock.advance(1)
            await settle()
        for _ in range(9):
            transport.chunks.put_nowait(full_set() + full_set(2))
            clock.advance(1)
            await settle()
        # bus_problem starts on and clears once every block has arrived; from
        # that first clear on, a 4 s missing block must never turn it back on.
        states = [m["bus_problem"] for m in values(sink, "bms_flux/bus/state")]
        assert states[-1] is False
        assert True not in states[states.index(False) :]
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_one_block_missing_over_five_seconds_turns_bus_problem_on() -> None:
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, packs, clock, snapshot_interval_s=1).run()
    )
    try:
        await settle()
        transport.chunks.put_nowait(full_set() + full_set(2))
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
        pia_gap = block(4, bytes(52), 1) + block(1, bytes(18), 1) + full_set(2)
        for _ in range(6):
            transport.chunks.put_nowait(pia_gap)
            clock.advance(1)
            await settle()
        # The gap is still open and passed 5 s, with no new frame from that
        # block; the problem flipped on without waiting for a read of it.
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True
        assert values(sink, "bms_flux/bus/state")[-1]["frames_per_second"] > 0
        # The PIA returns at t=7, closing a 7 s gap; the problem stays on until
        # 60 s have passed since the gap closed, then clears.
        for _ in range(60):
            transport.chunks.put_nowait(full_set() + full_set(2))
            clock.advance(1)
            await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True  # t=66: 59 s after
        transport.chunks.put_nowait(full_set() + full_set(2))
        clock.advance(1)
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False  # t=67: 60 s after
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_configured_pack_that_never_appears_keeps_bus_problem_on() -> None:
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, packs, clock, snapshot_interval_s=1).run()
    )
    try:
        await settle()
        # Frames flow all the time, but only pack 1 ever answers.
        for _ in range(8):
            transport.chunks.put_nowait(full_set())
            clock.advance(1)
            await settle()
        health = values(sink, "bms_flux/bus/state")[-1]
        assert health["frames_per_second"] > 0
        assert health["crc_errors"] == 0
        assert health["bus_problem"] is True
        assert all(m["bus_problem"] for m in values(sink, "bms_flux/bus/state"))
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_unconfigured_address_frames_change_nothing() -> None:
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock).run()
    )
    try:
        await settle()
        # A CRC-valid frame from an address nobody configured must not create
        # an address that is then missing for ever.
        transport.chunks.put_nowait(full_set() + full_set(9))
        await settle()
        assert values(sink, "bms_flux/unmapped_addresses")[-1]["unmapped_addresses"] == [9]
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
        for _ in range(8):
            transport.chunks.put_nowait(full_set())
            clock.advance(1)
            await settle()
        transport.chunks.put_nowait(full_set() + full_set(9))
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_fingerprint_mismatch_alone_is_not_a_bus_problem() -> None:
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, [Pack(address=1, serial="A")], clock).run()
    )
    try:
        await settle()
        transport.chunks.put_nowait(full_set())
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
        # The pack keeps answering, but its counters fall and the identity
        # guard latches a mismatch: the readings are still arriving.
        for _ in range(8):
            transport.chunks.put_nowait(pia(99) + block(4, bytes(52)) + block(1, bytes(18)))
            clock.advance(1)
            await settle()
        assert values(sink, "bms_flux/A/link")[-1] == "fingerprint_mismatch"
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_corruption_destroying_one_packs_frames_turns_bus_problem_on() -> None:
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, packs, clock, snapshot_interval_s=1).run()
    )
    try:
        await settle()
        transport.chunks.put_nowait(full_set() + full_set(2))
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
        # Real corruption destroys every frame from pack 1 for over 5 s, while
        # pack 2 keeps answering cleanly.
        for _ in range(12):
            transport.chunks.put_nowait(corrupt_full_set() + full_set(2))
            clock.advance(1)
            await settle()
        health = values(sink, "bms_flux/bus/state")[-1]
        assert health["crc_errors"] > 0
        assert health["bus_problem"] is True
        assert values(sink, "bms_flux/A/link")[-1] == "silent"
        assert values(sink, "bms_flux/B/link")[-1] == "ok"
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


# One pack-1 frame per block; pack 2 always answers in full.
PACK_1 = {"PIA": pia(), "PIB": block(4, bytes(52)), "PIC": block(1, bytes(18))}


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["PIA", "PIB", "PIC"])
async def test_any_single_block_turns_bus_problem_on_just_past_five_seconds(missing: str) -> None:
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(Bridge(transport, SeplosV3Decoder(), sink, packs, clock).run())
    rest = b"".join(data for name, data in PACK_1.items() if name != missing) + full_set(2)
    try:
        await settle()
        transport.chunks.put_nowait(full_set() + full_set(2))
        await settle()
        for _ in range(5):
            clock.advance(1)
            transport.chunks.put_nowait(rest)
            await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False  # exactly 5 s
        clock.advance(0.5)
        transport.chunks.put_nowait(rest)
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True  # 5.5 s
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_reopened_transport_does_not_hide_an_open_gap() -> None:
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(Bridge(transport, SeplosV3Decoder(), sink, packs, clock).run())
    try:
        await settle()
        transport.chunks.put_nowait(full_set() + full_set(2))
        await settle()
        for second in range(6):
            if second == 3:
                transport.generation += 1
            clock.advance(1)
            transport.chunks.put_nowait(full_set())
            await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_without_configured_packs_only_a_silent_bus_is_a_problem() -> None:
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    task = asyncio.create_task(Bridge(transport, SeplosV3Decoder(), sink, [], clock).run())
    try:
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True
        transport.chunks.put_nowait(full_set())
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
        clock.advance(60)
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.parametrize("step", [3600.0, 30.0, -30.0, -3600.0])
@pytest.mark.asyncio
async def test_a_stepped_system_clock_leaves_a_healthy_bus_alone(step: float) -> None:
    """Only the system clock moves (#49): no gap opened, so nothing may flip."""
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    clock.wall_step = 1_000_000.0
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, packs, clock, snapshot_interval_s=10).run()
    )
    try:
        await settle()
        for second in range(90):
            if second == 70:
                clock.wall_step += step
                before = len(values(sink, "bms_flux/bus/state"))
            transport.chunks.put_nowait(full_set() + full_set(2))
            clock.advance(1)
            await settle()
        after = values(sink, "bms_flux/bus/state")[before:]
        # The snapshot interval is kept too: one publish in each 10 s.
        assert len(after) == 2
        for health in after:
            assert health["bus_problem"] is False
            assert health["master_pack_seen"] is True
            assert health["frames_per_second"] == pytest.approx(6.0)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.parametrize("step", [3600.0, 30.0, 0.0, -30.0, -3600.0])
@pytest.mark.asyncio
async def test_a_lost_pack_is_noticed_on_time_when_the_system_clock_steps(step: float) -> None:
    packs = [Pack(address=1, serial="A"), Pack(address=2, serial="B")]
    transport, sink, clock = FakeTransport(), MemoryMQTT(), ManualClock()
    clock.wall_step = 1_000_000.0
    task = asyncio.create_task(
        Bridge(transport, SeplosV3Decoder(), sink, packs, clock, snapshot_interval_s=10).run()
    )
    try:
        await settle()
        transport.chunks.put_nowait(full_set() + full_set(2))
        await settle()
        assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is False
        # Pack 2 is lost just as the clock steps; pack 1 keeps answering.
        clock.wall_step += step
        states = []
        for _ in range(6):
            transport.chunks.put_nowait(full_set())
            clock.advance(1)
            await settle()
            states.append(values(sink, "bms_flux/bus/state")[-1]["bus_problem"])
        assert states == [False] * 5 + [True]
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_start_and_reconnect_are_timed_on_the_monotonic_clock() -> None:
    """Wall time is far from the monotonic reading here, as it is on a real host."""
    sink, clock = MemoryMQTT(), ManualClock()
    clock.wall_step = 1_000_000.0
    identity = PackIdentity([Pack(address=1, serial="A")], 60)
    bank = BankPublisher(sink, clock, identity, asyncio.Lock(), 10)
    clock.advance(6)
    frames = FrameSplitter().feed(full_set())
    bank.record_frames(frames, 0)
    for name in BLOCKS:
        bank.record_arrival(1, name)
    await bank.publish_health()
    # The first blocks came 6 s after the start: a gap that has only just closed.
    assert values(sink, "bms_flux/bus/state")[-1]["bus_problem"] is True
    # A reconnect repeats bus health at once, though nothing flipped.
    await bank.republish()
    assert len(values(sink, "bms_flux/bus/state")) == 2


def test_the_system_clock_measures_durations_apart_from_wall_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = SystemClock()
    monkeypatch.setattr("bms_flux.clock.time.time", lambda: 1_800_000_000.0)
    first = clock.monotonic()
    monkeypatch.setattr("bms_flux.clock.time.time", lambda: 1_700_000_000.0)
    assert clock.now() == 1_700_000_000.0
    assert 0 <= clock.monotonic() - first < 60
