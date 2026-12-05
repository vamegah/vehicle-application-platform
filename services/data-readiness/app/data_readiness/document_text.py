"""Labelled field blocks in extracted document text (task 6.12a; decided by the user on 2026-12-05, Decision 6).
A block is a run of consecutive `Label: value` lines. A blank line, a line that is not a known label, or a repeated label ends
the block. Labels are matched case-insensitively:
  vehicle            VIN, Model year, Trim, Plant, Build date
  component          Part number, Supplier batch
  software artifact  ECU, Firmware version, Calibration ID
A block whose labels belong to more than one entity type is ambiguous and is dropped. The text is read after NFC
normalization, with `\\n` line endings and no trailing spaces. Each block becomes the attributes of one source record, with the
canonical attribute names of normalizer.py, and goes through normalize() and the Entity_Resolver like an ingested record."""
from __future__ import annotations
import re
import unicodedata
from dataclasses import dataclass
LABELS = {
    "vin": ("vehicle", "vin"), "model year": ("vehicle", "modelYear"), "trim": ("vehicle", "trim"),
    "plant": ("vehicle", "plant"), "build date": ("vehicle", "buildDate"),
    "part number": ("component-instance", "partNumber"), "supplier batch": ("component-instance", "supplierBatch"),
    "ecu": ("software-artifact", "ecu"), "firmware version": ("software-artifact", "firmwareVersion"),
    "calibration id": ("software-artifact", "calibrationId"),
}
_LINE = re.compile(r"^\s*([A-Za-z][A-Za-z ]*?)\s*:\s*(\S.*)$")
@dataclass(frozen=True)
class Block:
    entity_type: str
    attributes: dict
def normalize_text(text: str) -> str:
    text = unicodedata.normalize("NFC", text).replace("\r\n", "\n").replace("\r", "\n")
    return "\n".join(line.rstrip() for line in text.split("\n"))
def extract_blocks(text: str) -> list[Block]:
    """The labelled field blocks of the text, in document order."""
    blocks: list[Block] = []
    current: dict[str, tuple[str, str]] = {}  # attribute name -> (entity type, value)
    def close() -> None:
        types = {entity for entity, _ in current.values()}
        if len(types) == 1:
            blocks.append(Block(types.pop(), {name: value for name, (_, value) in current.items()}))
        current.clear()
    for line in normalize_text(text).split("\n"):
        match = _LINE.match(line)
        label = LABELS.get(match.group(1).lower()) if match else None
        if label is None or label[1] in current:
            close()
            label = LABELS.get(match.group(1).lower()) if match else None  # a repeated label starts the next block
            if label is None:
                continue
        current[label[1]] = (label[0], match.group(2).strip())
    close()
    return blocks
