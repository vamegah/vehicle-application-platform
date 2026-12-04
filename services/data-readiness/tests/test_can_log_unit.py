"""Task 6.10 unit tests (no database): decoding a fictional MDF4 file with its DBC (asammdf reads the frames, cantools decodes
them). The fixtures are built by can_fixtures from the committed fictional DBC. Nothing here is real vehicle data."""
from __future__ import annotations
import os
import tempfile
from datetime import datetime, timedelta, timezone
import numpy as np
import pytest
from asammdf import MDF, Signal
from app.data_readiness import can_log
from app.data_readiness.can_log import CanLogError, TooManySamples, decode, file_id
from can_fixtures import (DBC, EXTENDED_ID, Frame, brake, build_mdf, engine, mux, odometer, standard_log)
DBC_FRAME_WITH_GEAR_7 = bytes([0, 0, 0, 7, 0, 0, 0, 0])  # FictEngine with GearState 7, which the DBC gives no label
def samples_of(result, message, signal):
    return [s for s in result.samples if s[2] == message and s[3] == signal]
def test_a_fixture_log_decodes_to_the_expected_signal_values():
    result = decode(build_mdf(standard_log(5)), DBC)
    assert (result.frames, result.decoded) == (11, 10)
    assert len(result.samples) == 5 * 3 + 5 * 1
    speed = samples_of(result, "FictEngine", "EngineSpeed")
    assert [s[4] for s in speed] == [800.0, 900.0, 1000.0, 1100.0, 1200.0]
    assert [s[5] for s in speed] == ["rpm"] * 5
    assert [s[4] for s in samples_of(result, "FictEngine", "CoolantTemp")] == [20, 21, 22, 23, 24]
    assert [s[5] for s in samples_of(result, "FictEngine", "CoolantTemp")] == ["degC"] * 5
    assert [s[4] for s in samples_of(result, "FictBrake", "BrakePressure")] == pytest.approx([10.5, 11.5, 12.5, 13.5, 14.5])
    assert [s[5] for s in samples_of(result, "FictBrake", "BrakePressure")] == ["bar"] * 5
def test_the_time_offsets_follow_the_frames():
    result = decode(build_mdf(standard_log(5)), DBC)
    speed = [s[1] for s in samples_of(result, "FictEngine", "EngineSpeed")]
    brake_times = [s[1] for s in samples_of(result, "FictBrake", "BrakePressure")]
    assert [round(b - a, 3) for a, b in zip(speed, speed[1:])] == [0.01] * 4
    assert [round(b - a, 3) for a, b in zip(speed, brake_times)] == [0.005] * 5
    assert speed == sorted(speed)
def test_an_enumerated_signal_carries_its_numeric_value_and_its_label():
    gear = samples_of(decode(build_mdf([engine(0)]), DBC), "FictEngine", "GearState")
    assert [(s[4], s[5], s[6]) for s in gear] == [(3.0, None, "Drive")]
    other = samples_of(decode(build_mdf([Frame(0, 256, DBC_FRAME_WITH_GEAR_7)]), DBC), "FictEngine", "GearState")
    assert [(s[4], s[6]) for s in other] == [(7.0, None)], "a value with no label has none"
def test_an_extended_frame_is_matched_by_its_extended_format():
    result = decode(build_mdf([odometer(123456.7)]), DBC)
    assert [(s[2], s[3], s[5]) for s in result.samples] == [("FictExtended", "Odometer", "km")]
    assert result.samples[0][4] == pytest.approx(123456.7)
def test_a_frame_in_the_wrong_format_is_rejected():
    standard_with_extended_id = Frame(0, EXTENDED_ID, odometer(1).data, extended=False)
    extended_with_standard_id = Frame(0.01, 256, engine(0).data, extended=True)
    result = decode(build_mdf([standard_with_extended_id, extended_with_standard_id]), DBC)
    assert (result.frames, result.decoded, result.samples) == (2, 0, [])
    assert set(result.rejected) == {(0, EXTENDED_ID, False, can_log.UNKNOWN_MESSAGE), (0, 256, True, can_log.UNKNOWN_MESSAGE)}
def test_a_multiplexed_message_yields_only_the_active_signals():
    result = decode(build_mdf([mux(0, 100.0, 0.0), mux(1, 50.5, 0.01)]), DBC)
    assert sorted((s[3], s[4]) for s in result.samples) == [("Mode", 0.0), ("Mode", 1.0), ("SensorA", 100.0), ("SensorB", 50.5)]
def test_unknown_ids_and_short_payloads_are_rejected_and_counted_per_group():
    short = Frame(0.02, 256, b"\x01\x02")
    log = standard_log(2) + [Frame(2.0, 999, b"\x01"), Frame(2.01, 999, b"\x02"), short, short]
    result = decode(build_mdf(log), DBC)
    assert (result.frames, result.decoded) == (4 + 1 + 2 + 2, 4)
    assert result.rejected == {(0, 999, False, can_log.UNKNOWN_MESSAGE): 3, (0, 256, False, can_log.UNDECODABLE): 2}
def test_the_channel_of_each_frame_is_kept():
    frames = [Frame(0, 256, engine(0).data, channel=0), Frame(0.01, 256, engine(1).data, channel=1)]
    result = decode(build_mdf(frames), DBC)
    assert sorted({s[0] for s in result.samples}) == [0, 1]
    assert {s[0]: s[4] for s in samples_of(result, "FictEngine", "EngineSpeed")} == {0: 800.0, 1: 900.0}
def test_the_file_start_time_is_a_timezone_aware_moment_near_now():
    started = decode(build_mdf([engine(0)]), DBC).started_at
    assert started is not None and started.tzinfo is not None
    assert abs(datetime.now(timezone.utc) - started) < timedelta(days=1)
def test_a_log_with_only_unknown_frames_is_accepted_with_every_frame_rejected():
    result = decode(build_mdf([Frame(0, 999, b"\x01"), Frame(0.01, 998, b"\x02")]), DBC)
    assert (result.frames, result.decoded, result.samples) == (2, 0, [])
def test_a_dbc_in_another_text_encoding_is_read():
    with_umlaut = DBC.replace(b'VERSION "FICTIONAL-DBC-1"', 'VERSION "FICTIONAL-D\u00dcR"'.encode("cp1252"))
    assert decode(build_mdf([engine(0)]), with_umlaut).decoded == 1
def plain_mdf() -> bytes:
    mdf = MDF(version="4.10")
    mdf.append(Signal(samples=np.array([1.0, 2.0, 3.0]), timestamps=np.array([0.0, 1.0, 2.0]), name="FictionalTemperature", unit="degC"))
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, "plain.mf4")
        mdf.save(path, overwrite=True)
        mdf.close()
        with open(path, "rb") as stream:
            return stream.read()
def test_an_mdf_without_can_bus_logging_is_an_error():
    with pytest.raises(CanLogError, match="no CAN bus logging"):
        decode(plain_mdf(), DBC)
def test_an_mdf_with_no_can_frames_is_an_error():
    with pytest.raises(CanLogError, match="no CAN"):
        decode(build_mdf([]), DBC)
@pytest.mark.parametrize("content", [b"not an mdf file", b"\x00" * 4096, b"MDF     4.10    " + b"\xff" * 200])
def test_a_file_that_is_not_an_mdf_is_an_error(content):
    with pytest.raises(CanLogError, match="MDF file cannot be read"):
        decode(content, DBC)
@pytest.mark.parametrize("dbc", [b"not a dbc at all", b"\xff\xfe\x00", b'VERSION ""\n', b"BO_ 1 Broken: x"])
def test_a_dbc_that_does_not_parse_or_defines_no_message_is_an_error(dbc):
    with pytest.raises(CanLogError, match="DBC file"):
        decode(build_mdf([engine(0)]), dbc)
def test_a_log_over_the_sample_limit_is_refused(monkeypatch):
    monkeypatch.setattr(can_log, "MAX_SAMPLES", 10)
    with pytest.raises(TooManySamples):
        decode(build_mdf(standard_log(5)), DBC)
    assert len(decode(build_mdf([engine(0), brake(0, 0.01)]), DBC).samples) == 4
def test_the_file_id_is_deterministic_and_depends_on_all_four_parts():
    a, b = "a" * 64, "b" * 64
    t1, t2 = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
    base = file_id(t1, "FICT-SYS", a, b)
    assert base == file_id(t1, "FICT-SYS", a, b)
    assert len({base, file_id(t2, "FICT-SYS", a, b), file_id(t1, "FICT-OTHER", a, b), file_id(t1, "FICT-SYS", b, b), file_id(t1, "FICT-SYS", a, a)}) == 5
