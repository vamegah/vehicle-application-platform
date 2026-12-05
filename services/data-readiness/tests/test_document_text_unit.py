"""Task 6.12a unit tests of the labelled field blocks (Decision 6): what a block is, the labels, and the text normalization."""
from __future__ import annotations
import unicodedata
from app.data_readiness.document_text import Block, extract_blocks, normalize_text
def test_a_block_of_vehicle_labels_becomes_one_vehicle_record():
    text = ("Fictional service bulletin\n\nVIN: 1FICT00000TEST001\nModel year: 2027\nTrim: FICTIONAL-TRIM\nPlant: FICTIONAL-PLANT\n"
            "Build date: 2026-11-02\n\nEnd of bulletin\n")
    assert extract_blocks(text) == [Block("vehicle", {"vin": "1FICT00000TEST001", "modelYear": "2027", "trim": "FICTIONAL-TRIM",
                                                      "plant": "FICTIONAL-PLANT", "buildDate": "2026-11-02"})]
def test_component_and_software_blocks_are_found_in_document_order():
    text = "Part number: FICT-PN-1\nSupplier batch: FICT-B-1\n\nECU: FICT-ECU\nFirmware version: 1.2.3\nCalibration ID: FICT-CAL\n"
    assert [b.entity_type for b in extract_blocks(text)] == ["component-instance", "software-artifact"]
def test_labels_are_matched_case_insensitively_and_values_are_trimmed():
    assert extract_blocks("vin :   X1  \nMODEL YEAR: 2027") == [Block("vehicle", {"vin": "X1", "modelYear": "2027"})]
def test_a_line_that_is_not_a_known_label_ends_the_block():
    blocks = extract_blocks("VIN: A\nNote: ignored\nTrim: B")
    assert blocks == [Block("vehicle", {"vin": "A"}), Block("vehicle", {"trim": "B"})]
def test_a_repeated_label_starts_the_next_block():
    assert extract_blocks("VIN: A\nTrim: T\nVIN: B") == [Block("vehicle", {"vin": "A", "trim": "T"}), Block("vehicle", {"vin": "B"})]
def test_a_block_that_mixes_entity_types_is_dropped():
    assert extract_blocks("VIN: A\nPart number: P\n") == []
def test_a_label_without_a_value_or_text_without_labels_gives_no_block():
    assert extract_blocks("VIN:\nVIN:   \nJust prose: with a colon\n") == []
    assert extract_blocks("") == []
def test_text_is_normalized_to_nfc_lf_and_no_trailing_spaces():
    decomposed = unicodedata.normalize("NFD", "Trim: \u00c5ngstr\u00f6m")
    assert decomposed != unicodedata.normalize("NFC", decomposed)
    assert normalize_text(f"{decomposed}   \r\nVIN: A\t\rPlant: B") == "Trim: \u00c5ngstr\u00f6m\nVIN: A\nPlant: B"
    assert extract_blocks(f"VIN: A\r\n{decomposed}\r\n") == [Block("vehicle", {"vin": "A", "trim": "\u00c5ngstr\u00f6m"})]
