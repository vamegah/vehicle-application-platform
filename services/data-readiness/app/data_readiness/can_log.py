"""CAN log ingestion (task 6.10, Requirements 2.3 and 26.5; decided by the user on 2026-12-04).
decode() reads the CAN bus-logging frames of an uploaded ASAM MDF4 file with asammdf and decodes each frame with the
supplied DBC through cantools: a frame is matched by its ID and its standard or extended form, multiplexed signals follow
cantools, and the numeric value, unit, and enumeration label of every signal become one sample. A frame with an ID the DBC
does not define, or that does not decode, is rejected and counted per channel, ID, and reason. store() writes the result in
the caller's tenant transaction: an ingestion that is already completed, the can_log row (its id, the canLogFileId, is a
deterministic UUID of tenant, source system, and the SHA-256 of the MDF and of the DBC), the samples linked to that id, and
one dead-letter summary per rejected group. The same MDF with the same DBC is a duplicate and stores nothing again. Neither
file's bytes are kept (ADR-012). The counts of the ingestion are frames: received, accepted (decoded), rejected, duplicate."""
from __future__ import annotations
import io
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
import psycopg
from psycopg.types.json import Jsonb
from .pipeline import SCHEMA, get_ingestion
MAX_MDF_BYTES = 16 * 1024 * 1024
MAX_DBC_BYTES = 1024 * 1024
MAX_SAMPLES = 500_000
INSERT_CHUNK = 50_000  # samples per INSERT statement
CAN_LOG_NAMESPACE = uuid.UUID("c1a5e0d2-7f3b-4a98-b6d4-2e9f8a1c5b73")
UNKNOWN_MESSAGE = "no message with this ID and frame format in the DBC"
UNDECODABLE = "the frame does not decode with the DBC"
class CanLogError(Exception):
    """The upload cannot be decoded at all (a 400): not an MDF4 file, not a DBC, or no CAN frames."""
class TooManySamples(Exception):
    """The file decodes to more samples than one upload may hold (a 413)."""
@dataclass
class DecodedLog:
    frames: int = 0
    decoded: int = 0
    started_at: datetime | None = None
    samples: list[tuple] = field(default_factory=list)  # (channel, time offset, message, signal, value, unit, label)
    rejected: dict[tuple, int] = field(default_factory=dict)  # (channel, arbitration id, extended, reason) -> frames
def file_id(tenant: str, source_system: str, mdf_sha256: str, dbc_sha256: str) -> str:
    return str(uuid.uuid5(CAN_LOG_NAMESPACE, f"{tenant}|{source_system}|{mdf_sha256}|{dbc_sha256}"))
def _load_database(dbc: bytes):
    import cantools
    try:
        text = dbc.decode("utf-8")
    except UnicodeDecodeError:
        text = dbc.decode("cp1252", errors="replace")
    try:
        database = cantools.database.load_string(text, database_format="dbc", strict=False)
    except Exception as error:  # noqa: BLE001 - cantools raises several parse error types
        raise CanLogError("The DBC file cannot be parsed.") from error
    if not database.messages:
        raise CanLogError("The DBC file defines no messages.")
    return database
def _open_mdf(mdf: bytes):
    from asammdf import MDF
    try:
        return MDF(io.BytesIO(mdf))
    except Exception as error:  # noqa: BLE001 - asammdf raises MdfException and format errors
        raise CanLogError("The MDF file cannot be read.") from error
def _start_time(handle) -> datetime | None:
    start = getattr(getattr(handle, "header", None), "start_time", None)
    if not isinstance(start, datetime):
        return None
    return start if start.tzinfo else start.replace(tzinfo=timezone.utc)
def decode(mdf: bytes, dbc: bytes) -> DecodedLog:
    """Decode every CAN frame of the MDF with the DBC; see the module text. Raises CanLogError or TooManySamples."""
    from asammdf.blocks.utils import MdfException
    database = _load_database(dbc)
    handle = _open_mdf(mdf)
    result = DecodedLog(started_at=_start_time(handle))
    lookup: dict[tuple[int, bool], tuple | None] = {}
    try:
        groups = [int(g) for g in handle.bus_logging_map.get("CAN", [])]
        if not groups:
            raise CanLogError("The MDF file holds no CAN bus logging.")
        for group in groups:
            if "CAN_DataFrame.ID" not in {channel.name for channel in handle.groups[group].channels}:
                continue  # the error-frame and remote-frame groups of a bus log carry no payload to decode
            try:
                ids = handle.get("CAN_DataFrame.ID", group=group)
                extended = handle.get("CAN_DataFrame.IDE", group=group).samples
                lengths = handle.get("CAN_DataFrame.DataLength", group=group).samples
                payloads = handle.get("CAN_DataFrame.DataBytes", group=group).samples
                channels = handle.get("CAN_DataFrame.BusChannel", group=group).samples
            except MdfException as error:
                raise CanLogError("The CAN frames of the MDF file are incomplete.") from error
            for offset, frame_id, ide, length, data, channel in zip(ids.timestamps, ids.samples, extended, lengths, payloads, channels):
                result.frames += 1
                frame_id, ide, channel = int(frame_id), bool(ide), int(channel)
                if (frame_id, ide) not in lookup:
                    try:
                        message = database.get_message_by_frame_id(frame_id)
                    except KeyError:
                        message = None
                    lookup[(frame_id, ide)] = None if message is None or message.is_extended_frame != ide else (
                        message, {s.name: s for s in message.signals})
                entry = lookup[(frame_id, ide)]
                if entry is None:
                    _reject(result, channel, frame_id, ide, UNKNOWN_MESSAGE)
                    continue
                message, signals = entry
                try:
                    values = message.decode(bytes(data[:int(length)]), decode_choices=False, scaling=True)
                except Exception:  # noqa: BLE001 - a short or malformed payload is a rejected frame, not a failed upload
                    _reject(result, channel, frame_id, ide, UNDECODABLE)
                    continue
                result.decoded += 1
                for name, value in values.items():
                    signal = signals[name]
                    label = signal.choices.get(int(value)) if signal.choices and float(value).is_integer() else None
                    result.samples.append((channel, float(offset), message.name, name, float(value), signal.unit or None,
                                           None if label is None else str(label)))
                if len(result.samples) > MAX_SAMPLES:
                    raise TooManySamples()
    finally:
        handle.close()
    if result.frames == 0:
        raise CanLogError("The MDF file holds no CAN data frames.")
    return result
def _reject(result: DecodedLog, channel: int, frame_id: int, extended: bool, reason: str) -> None:
    key = (channel, frame_id, extended, reason)
    result.rejected[key] = result.rejected.get(key, 0) + 1
def known_frames(conn: psycopg.Connection, tenant: str, source_system: str, mdf_sha256: str, dbc_sha256: str) -> int | None:
    """The frame count of the same MDF with the same DBC when it was already ingested, else None."""
    row = conn.execute(f"SELECT frame_count FROM {SCHEMA}.can_log WHERE id = %s", (file_id(tenant, source_system, mdf_sha256, dbc_sha256),)).fetchone()
    return None if row is None else row[0]
def store(conn: psycopg.Connection, tenant: str, source_system: str, mdf_sha256: str, dbc_sha256: str, mdf_size: int, dbc_size: int,
          decoded: DecodedLog | None, duplicate_frames: int | None = None) -> dict:
    """Record the ingestion and, for a new file, its samples; return the contract's Ingestion (already completed)."""
    fid = file_id(tenant, source_system, mdf_sha256, dbc_sha256)
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (int.from_bytes(uuid.UUID(fid).bytes[:8], "big", signed=True),))
    row = conn.execute(f"SELECT frame_count FROM {SCHEMA}.can_log WHERE id = %s", (fid,)).fetchone()
    if row is not None:
        duplicate_frames = row[0]
    ingestion = str(uuid.uuid4())
    if duplicate_frames is not None:
        _ingestion(conn, ingestion, tenant, source_system, received=duplicate_frames, duplicate=duplicate_frames)
        return get_ingestion(conn, ingestion)
    assert decoded is not None
    rejected = decoded.frames - decoded.decoded
    _ingestion(conn, ingestion, tenant, source_system, received=decoded.frames, accepted=decoded.decoded, rejected=rejected)
    conn.execute(
        f"INSERT INTO {SCHEMA}.can_log (id, tenant_id, ingestion_id, source_system, mdf_sha256, dbc_sha256, mdf_size, dbc_size, frame_count, "
        "decoded_frame_count, signal_sample_count, started_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (fid, tenant, ingestion, source_system, mdf_sha256, dbc_sha256, mdf_size, dbc_size, decoded.frames, decoded.decoded,
         len(decoded.samples), decoded.started_at))
    for start in range(0, len(decoded.samples), INSERT_CHUNK):  # COPY is not available under row-level security, so insert from arrays
        chunk = decoded.samples[start:start + INSERT_CHUNK]
        columns = list(zip(*chunk))
        conn.execute(
            f"INSERT INTO {SCHEMA}.decoded_signal (tenant_id, can_log_id, sample_index, channel, time_offset, message, signal, value, unit, label) "
            "SELECT %s, %s, t.* FROM unnest(%s::int[], %s::int[], %s::float8[], %s::text[], %s::text[], %s::float8[], %s::text[], %s::text[]) AS t",
            (tenant, fid, list(range(start, start + len(chunk))), *(list(c) for c in columns)))
    for index, ((channel, frame_id, extended, reason), frames) in enumerate(sorted(decoded.rejected.items(), key=str)):
        summary = json.dumps({"canLogFileId": fid, "channel": channel, "arbitrationId": frame_id, "extended": extended, "frames": frames},
                             sort_keys=True).encode("utf-8")
        conn.execute(f"INSERT INTO {SCHEMA}.dead_letter_ingestion (id, tenant_id, source_system, payload_bytes, errors, ingestion_id, "
                     "record_index) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                     (str(uuid.uuid4()), tenant, source_system, summary, Jsonb([{"pointer": "/frames", "message": reason}]), ingestion, index))
    return get_ingestion(conn, ingestion)
def _ingestion(conn: psycopg.Connection, ingestion: str, tenant: str, source_system: str, received: int, accepted: int = 0,
               rejected: int = 0, duplicate: int = 0) -> None:
    conn.execute(f"INSERT INTO {SCHEMA}.ingestion (id, tenant_id, source_type, source_system, status, completed_at, received, accepted, "
                 "rejected, duplicate) VALUES (%s, %s, 'can-log', %s, 'completed', now(), %s, %s, %s, %s)",
                 (ingestion, tenant, source_system, received, accepted, rejected, duplicate))
