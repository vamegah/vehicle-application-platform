"""FICTIONAL fixture PDFs for the compose stack (task 7.5c). No real automaker data.

`pdf_bytes(lines)` builds a minimal, valid, one-page PDF (PDF 1.4, Helvetica, one text line per entry) with a correct
cross-reference table, so Apache PDFBox in legacy-integration parses it like any other PDF. The committed fixtures under
platform/fixtures/documents/ are the output of `python platform/tests/fictional_pdf.py --write`; a static test checks
that they still equal it. The smoke tests use the same function to drop a new document into the mounted directory.
"""
from __future__ import annotations

import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parent.parent
FIXTURES = PLATFORM / "fixtures" / "documents"

# The two seed tenants (the one SEED_TENANT_IDS value of platform/docker-compose.yml).
TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"


def bulletin(number: str, vin: str, trim: str) -> list[str]:
    """A FICTIONAL service bulletin in the line format the data-readiness document parser reads."""
    return [f"FICTIONAL service bulletin {number} (seed data, not real)", "", f"VIN: {vin}", "Model year: 2027", f"Trim: {trim}",
            "Plant: FICTIONAL-PLANT", "Build date: 2026-11-02"]


# (tenant, key in the source, lines). VINs use only the allowed VIN characters (no I, O, Q) and are fictional.
DOCUMENTS = [
    (TENANT_A, "service-bulletins/FICT-SB-A001.pdf", bulletin("FICT-SB-A001", "FKCTA0000000SD001", "FICT-TRIM-SEED-A1")),
    (TENANT_B, "service-bulletins/FICT-SB-B001.pdf", bulletin("FICT-SB-B001", "FKCTB0000000SD002", "FICT-TRIM-SEED-B1")),
]


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def pdf_bytes(lines: list[str]) -> bytes:
    if any(ord(ch) > 126 or ord(ch) < 32 for line in lines for ch in line):
        raise ValueError("fixture lines are printable ASCII")
    ops = ["BT", "/F1 10 Tf", "12 TL", "40 750 Td"] + [f"({_escape(line)}) Tj T*" for line in lines] + ["ET"]
    stream = "\n".join(ops).encode("ascii")
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>",
        b"<< /Length " + str(len(stream)).encode("ascii") + b" >>\nstream\n" + stream + b"\nendstream",
    ]
    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = []
    for number, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out += f"{number} 0 obj\n".encode("ascii") + body + b"\nendobj\n"
    xref = len(out)
    out += f"xref\n0 {len(objects) + 1}\n".encode("ascii") + b"0000000000 65535 f \n"
    for offset in offsets:
        out += f"{offset:010d} 00000 n \n".encode("ascii")
    out += f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode("ascii")
    return bytes(out)


def expected_fixtures() -> dict[Path, bytes]:
    return {FIXTURES / tenant / key: pdf_bytes(lines) for tenant, key, lines in DOCUMENTS}


def main(argv: list[str]) -> int:
    if argv != ["--write"]:
        print("usage: python platform/tests/fictional_pdf.py --write", file=sys.stderr)
        return 2
    for path, data in expected_fixtures().items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        print(f"wrote {path.relative_to(PLATFORM.parent).as_posix()} ({len(data)} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
