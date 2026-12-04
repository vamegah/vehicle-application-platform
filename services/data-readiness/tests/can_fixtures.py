"""Fictional CAN log fixtures of the task 6.10 tests (not a test module): the committed DBC and an MDF4 file built with
python-can's MF4 writer from frames that cantools encodes with that DBC. Nothing here is real vehicle data."""
from __future__ import annotations
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
import can
import cantools
from can.io.mf4 import MF4Writer
DBC_PATH = Path(__file__).resolve().parent / "fixtures" / "fictional.dbc"
DBC = DBC_PATH.read_bytes()
DATABASE = cantools.database.load_string(DBC.decode("utf-8"), database_format="dbc")
EXTENDED_ID = 0x00FF1234
@dataclass(frozen=True)
class Frame:
    offset: float  # seconds after the first frame
    arbitration_id: int
    data: bytes
    extended: bool = False
    channel: int = 0
def engine(i: int, offset: float = 0.0) -> Frame:
    """FictEngine: speed 800 + 100 i rpm, coolant 20 + i degC, gear Drive."""
    return Frame(offset, 256, DATABASE.get_message_by_name("FictEngine").encode({"EngineSpeed": 800 + 100 * i, "CoolantTemp": 20 + i, "GearState": 3}))
def brake(i: int, offset: float = 0.0) -> Frame:
    return Frame(offset, 512, DATABASE.get_message_by_name("FictBrake").encode({"BrakePressure": 10.5 + i}))
def odometer(km: float, offset: float = 0.0) -> Frame:
    return Frame(offset, EXTENDED_ID, DATABASE.get_message_by_name("FictExtended").encode({"Odometer": km}), extended=True)
def mux(mode: int, value: float, offset: float = 0.0) -> Frame:
    name = "SensorA" if mode == 0 else "SensorB"
    return Frame(offset, 768, DATABASE.get_message_by_name("FictMux").encode({"Mode": mode, name: value}))
def build_mdf(frames: list[Frame]) -> bytes:
    """An MDF4 file with the frames as CAN bus logging."""
    started = time.time()
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "fictional.mf4"
        writer = MF4Writer(str(path))
        try:
            for frame in frames:
                writer.on_message_received(can.Message(timestamp=started + frame.offset, arbitration_id=frame.arbitration_id, data=frame.data,
                                                       is_extended_id=frame.extended, channel=frame.channel))
        finally:
            writer.stop()
        return path.read_bytes()
def standard_log(count: int = 5) -> list[Frame]:
    """Engine and brake frames alternating every 5 ms, then one frame no DBC message defines (ID 999)."""
    frames = []
    for i in range(count):
        frames += [engine(i, i * 0.01), brake(i, i * 0.01 + 0.005)]
    return frames + [Frame(count * 0.01 + 1, 999, b"\x01\x02")]
