"""Task 4.11 property tests (Hypothesis, 100 examples each) of Property 34: for any ACL-mapped payload, any permutation
of its object keys at every nesting level, any insignificant whitespace, and any \\u escaping of string characters, the
contentHash is unchanged. The cross-language half: every variant of the shared corpus (libs/test-vectors/events.json
layoutIndependence, hashed by the contract reference rules) hashes to the reference value, which the Java library's
property asserts too. All data is fictional."""
from __future__ import annotations

# Feature: autoreliance-phase1-foundation-release-wedge, Property 34: Content hash is independent of JSON layout

import json
import random
from pathlib import Path

from hypothesis import given, settings
from hypothesis import strategies as st

from autoreliance_events import canonical_json, content_hash

REPO = Path(__file__).resolve().parents[4]
CORPUS = json.loads((REPO / "libs/test-vectors/events.json").read_text(encoding="utf-8"))["layoutIndependence"]
WHITESPACE = ["", " ", "  ", "\t", "\n", "\r\n", " \n\t "]
MAX_SAFE = 2**53 - 1


def relayout(value, rng: random.Random) -> str:
    """The same JSON value with object keys shuffled at every level, random whitespace, and random \\u escapes."""
    def ws():
        return rng.choice(WHITESPACE)

    def string(s: str) -> str:
        out = ['"']
        for ch in s:
            code = ord(ch)
            if ch in '"\\' or code < 0x20 or rng.randrange(4) == 0:
                if code > 0xFFFF:  # a supplementary character as its UTF-16 surrogate pair
                    code -= 0x10000
                    out.append(f"\\u{0xD800 + (code >> 10):04x}\\u{0xDC00 + (code & 0x3FF):04x}")
                else:
                    out.append(f"\\u{code:04x}")
            else:
                out.append(ch)
        out.append('"')
        return "".join(out)

    def write(v) -> str:
        if isinstance(v, dict):
            keys = list(v)
            rng.shuffle(keys)
            sep = ws() + "," + ws()
            return "{" + ws() + sep.join(string(k) + ws() + ":" + ws() + write(v[k]) for k in keys) + ws() + "}"
        if isinstance(v, list):
            sep = ws() + "," + ws()
            return "[" + ws() + sep.join(write(x) for x in v) + ws() + "]"
        if isinstance(v, str):
            return string(v)
        return json.dumps(v)  # int, bool, None

    return ws() + write(value) + ws()


keys = st.text(alphabet="abzAZ_-09 \u00e4\u20ac\ufb33\u0301\U0001f600", max_size=4)
strings = st.text(alphabet=st.characters(min_codepoint=0, max_codepoint=0x7F) | st.sampled_from("\u00e4\u20ac\u2028\u90e8\ufb33\U0001f697"),
                  max_size=10)
leaves = st.none() | st.booleans() | st.integers(-MAX_SAFE, MAX_SAFE) | strings
values = st.recursive(leaves, lambda inner: st.lists(inner, max_size=3) | st.dictionaries(keys, inner, max_size=4), max_leaves=12)
payloads = st.dictionaries(keys, values, max_size=5)


@settings(max_examples=100, deadline=None)
@given(payload=payloads, seed=st.integers(0, 2**32 - 1))
def test_any_key_order_whitespace_and_escaping_yields_the_same_content_hash(payload, seed):
    expected = content_hash(payload)
    rng = random.Random(seed)
    for _ in range(5):
        text = relayout(payload, rng)
        reparsed = json.loads(text)
        assert content_hash(reparsed) == expected, text
        assert canonical_json(reparsed) == canonical_json(payload)


def test_every_corpus_payload_hashes_to_the_reference_value():
    assert len(CORPUS) >= 40
    for c in CORPUS:
        assert canonical_json(c["payload"]) == c["canonical"], c["name"]
        assert content_hash(c["payload"]) == c["sha256"], c["name"]


@settings(max_examples=100, deadline=None)
@given(index=st.integers(0, len(CORPUS) - 1), seed=st.integers(0, 2**32 - 1))
def test_every_layout_of_a_corpus_payload_hashes_to_the_reference_value(index, seed):
    c = CORPUS[index]
    text = relayout(c["payload"], random.Random(seed))
    assert content_hash(json.loads(text)) == c["sha256"], f"{c['name']}: {text}"
