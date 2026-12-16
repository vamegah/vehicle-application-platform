"""Task 7.11, Property 33 (Req 3.17): the read-only storage adapter refuses foreign buckets and keys.

For generated tenant registries (shared and dedicated layouts), environment names, buckets, and keys, any text-object URI whose
bucket is not what the target tenant's layout resolves to, or whose key does not start with `<tenantId>/text/`, is refused by
`get_object` and `head_object` before the credential is read, a client is built, or an HTTP request is sent. The adapter uses a
real boto3 client with a `before-send` hook that records every request, pointed at a local S3 stub that counts what it receives;
both see zero requests. `check_raw_identifier` (raw role, never requested) refuses the same way. A tenant that is not in the
registry is refused for every URI (an invalid layout entry stops the resolver at startup, task 7.12, so no loaded tenant is
refused at run time). The resolved bucket with a well-formed key is accepted: each
operation sends exactly one request, to `/<bucket>/<key>`. The oracle `valid` is written independently of the adapter. All
tenant IDs and values are fictional.
"""
from __future__ import annotations

import threading
import urllib.parse
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import boto3
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from app.data_readiness.storage import LayoutResolver, StorageProvider, StorageRefused, StorageSettings

DEDICATED_ENTRY = {"storage.layout": "dedicated", "storage.layout.reason": "physical-isolation",
                   "storage.layout.approval-ref": "DEC-2026-12-12-fictional-33", "storage.layout.approved-at": "2026-12-12"}
TAIL_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.~!"
ROLES = ("raw", "text")
REGISTERED, UNKNOWN = "registered", "unknown"


# ------------------------------------------------------------------------------------------------ the recording store
class _Stub(BaseHTTPRequestHandler):
    received: list[str] = []

    def _answer(self, body: bytes) -> None:
        _Stub.received.append(f"{self.command} {urllib.parse.unquote(urllib.parse.urlsplit(self.path).path)}")
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("ETag", '"fictional"')
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        self._answer(b"fictional text")

    def do_HEAD(self):  # noqa: N802
        self._answer(b"fictional text")

    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def stub():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Stub)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


class Recorder:
    """The credential source, the client factory (a real boto3 client with a before-send hook), and what each saw."""

    def __init__(self):
        self.credential_reads, self.clients, self.sent = 0, 0, []

    def credentials(self, tenant):
        self.credential_reads += 1
        return "FICTIONAL-KEY", "FICTIONAL-SECRET"

    def factory(self, *args, **kwargs):
        self.clients += 1
        client = boto3.client(*args, **kwargs)
        client.meta.events.register("before-send.s3", lambda request, **_: self.sent.append(f"{request.method} {request.url}"))
        return client


# ------------------------------------------------------------------------------------------------ the generated world
@dataclass(frozen=True)
class World:
    env: str
    layouts: dict  # tenant -> dedicated (bool), including an unknown target's would-be layout
    target: str
    kind: str

    def bucket(self, role: str = "text", tenant: str | None = None) -> str:
        tenant = tenant or self.target
        return f"autoreliance-{role}-{self.env}" + (f"-{tenant}" if self.layouts[tenant] else "")

    def prefix(self, role: str = "text") -> str:
        return f"{self.target}/{role}/"

    def others(self) -> list[str]:
        return [t for t in self.layouts if t != self.target]

    def registry(self) -> list[str]:
        return [t for t in self.layouts if not (self.kind == UNKNOWN and t == self.target)]

    def entry(self, tenant: str):
        return DEDICATED_ENTRY if self.layouts[tenant] else None


uuids = st.uuids(version=4).map(str)


@st.composite
def worlds(draw):
    env = draw(st.text("abcdefghijklmnopqrstuvwxyz0123456789", min_size=2, max_size=8))
    tenants = draw(st.lists(uuids, min_size=3, max_size=5, unique=True))
    layouts = {t: draw(st.booleans()) for t in tenants}
    kind = draw(st.sampled_from((REGISTERED, UNKNOWN)))
    # The last tenant is the unknown one when the target is UNKNOWN; otherwise the target is one of the others.
    target = tenants[-1] if kind == UNKNOWN else draw(st.sampled_from(tenants[:-1]))
    return World(env, layouts, target, kind)


segments = st.text(TAIL_CHARS, min_size=1, max_size=20).filter(lambda s: s not in (".", ".."))
tails = st.lists(segments, min_size=1, max_size=4).map("/".join)


def look_alike(value: str, at: int) -> str:
    i = at % len(value)
    c = value[i]
    replacement = {"a": "\u0430", "e": "\u0435", "o": "\u043e", "c": "\u0441", "-": "\u2010"}.get(
        c, c.upper() if c.isalpha() else "\uff10")
    return value[:i] + replacement + value[i + 1:]


def other_role(role: str) -> str:
    return "raw" if role == "text" else "text"


def foreign_buckets(w: World, role: str):
    b = w.bucket(role)
    other_env = w.env + "x" if len(w.env) < 8 else w.env[1:]
    dedicated = w.layouts[w.target]
    kinds = []
    for other in w.others():
        for r in ROLES:
            kinds.append(st.just(f"autoreliance-{r}-{w.env}-{other}"))
    if dedicated:
        kinds += [st.just(f"autoreliance-{r}-{w.env}") for r in ROLES]
    kinds += [
        st.just(f"autoreliance-{other_role(role)}-{w.env}" + (f"-{w.target}" if dedicated else "")),
        st.just(f"autoreliance-{role}-{w.env}" + ("" if dedicated else f"-{w.target}")),
        st.just(f"autoreliance-{role}-{other_env}" + (f"-{w.target}" if dedicated else "")),
        st.text("-a0x .", min_size=1, max_size=5).map(lambda s: b + s),
        st.integers(1, len(b) - 1).map(lambda n: b[:n]),
        st.just(b.upper()),
        st.integers(1, 35).map(lambda n: f"autoreliance-{role}-{w.env}-{w.target[:n]}"),
        st.integers(0, len(b) - 1).map(lambda i: look_alike(b, i)),
        st.text(max_size=70),
    ]
    return st.one_of(kinds).filter(lambda x: x != b)


def foreign_keys(w: World, role: str):
    p, t = w.prefix(role), w.target
    kinds = [tails.map(lambda x, o=o: f"{o}/{role}/{x}") for o in w.others()]
    kinds += [
        tails.map(lambda x: f"{t}/{other_role(role)}/{x}"),
        tails.map(lambda x: f"{t}/{role}{x}"),
        tails.map(lambda x: f"{t}{role}/{x}"),
        st.just(p),
        st.just(p[:-1]),
        tails.map(lambda x: f"{p}documents/../{x}"),
        tails.map(lambda x: f"{p}documents/{x}/.."),
        tails.map(lambda x: f"{p}documents//{x}"),
        tails.map(lambda x: f"{p}documents/./{x}"),
        tails.map(lambda x: f"{p}documents/{x}/"),
        tails.map(lambda x: f"{p}documents/{x}/."),
        st.tuples(tails, st.sampled_from(["\\", "\x00", "\x09", "\x0a", "\x1f", "\x7f"])).map(lambda a: f"{p}documents/{a[0]}{a[1]}y"),
        st.just(p + "documents/" + "a" * (1025 - len(p + "documents/"))),
        tails.map(lambda x: f"/{p}{x}"),
        tails.map(lambda x: f"{t.upper()}/{role}/{x}"),
        tails.map(lambda x: f"{t}%2F{role}/{x}"),
        st.tuples(st.integers(0, len(t) - 1), tails).map(lambda a: f"{look_alike(t, a[0])}/{role}/{a[1]}"),
        st.tuples(st.integers(1, 35), tails).map(lambda a: f"{t[:a[0]]}/{role}/{a[1]}"),
        st.text(max_size=80),
    ]
    return st.one_of(kinds).filter(lambda k: not valid(w, role, f"s3://{w.bucket(role)}/{k}"))


def valid(w: World, role: str, uri: str) -> bool:
    """The oracle, independent of the adapter: the target is registered, the URI names exactly the
    resolved bucket, and the key is under `<tenantId>/<role>/documents/` (the adapter's document prefix, inside the
    `<tenantId>/<role>/` prefix of Property 33) with something after it, at most 1024 characters, no backslash or control character,
    and no empty, `.`, or `..` segment (the rules of the Java adapter, open item 2026-12-16)."""
    if w.kind != REGISTERED:
        return False
    head = f"s3://{w.bucket(role)}/"
    if not uri.startswith(head):
        return False
    key = uri[len(head):]
    documents = f"{w.target}/{role}/documents/"
    if not key.startswith(documents) or len(key) <= len(documents) or len(key) > 1024:
        return False
    if any(c == "\\" or ord(c) < 0x20 or ord(c) == 0x7F for c in key):
        return False
    return all(segment not in ("", ".", "..") for segment in key.split("/"))


def well_formed(w: World, role: str):
    return tails.map(lambda x: f"s3://{w.bucket(role)}/{w.prefix(role)}documents/{x}")


@st.composite
def foreign_bucket_uris(draw):
    w = draw(worlds())
    role = draw(st.sampled_from(ROLES))
    return w, role, f"s3://{draw(foreign_buckets(w, role))}/{w.prefix(role)}documents/{draw(tails)}"


@st.composite
def foreign_key_uris(draw):
    w = draw(worlds())
    role = draw(st.sampled_from(ROLES))
    return w, role, f"s3://{w.bucket(role)}/{draw(foreign_keys(w, role))}"


@st.composite
def any_uris(draw):
    w = draw(worlds())
    role = draw(st.sampled_from(ROLES))
    bucket = draw(st.one_of(foreign_buckets(w, role), st.just(w.bucket(role))))
    key = draw(st.one_of(foreign_keys(w, role), tails.map(lambda x: f"{w.prefix(role)}documents/{x}")))
    return w, role, f"s3://{bucket}/{key}"


@st.composite
def resolved_uris(draw):
    w = draw(worlds().filter(lambda w: w.kind == REGISTERED))
    return w, draw(well_formed(w, "text"))


# ------------------------------------------------------------------------------------------------ the adapter under test
def adapter(w: World, endpoint: str, recorder: Recorder) -> StorageProvider:
    layouts = LayoutResolver(w.env, w.registry(), lambda tenant: (w.entry(tenant), 1 if w.entry(tenant) else None), lambda: 1000.0)
    return StorageProvider(layouts, StorageSettings(endpoint, "eu-central-1", True), recorder.credentials, recorder.factory,
                           process_id="data-readiness/storage-adapter")


def assert_refused_with_zero_requests(w: World, role: str, uri: str, endpoint: str) -> None:
    _Stub.received.clear()
    recorder = Recorder()
    provider = adapter(w, endpoint, recorder)
    if role == "text":
        with pytest.raises(StorageRefused):
            provider.get_object(w.target, uri, 1024)
        with pytest.raises(StorageRefused):
            provider.head_object(w.target, uri)
    with pytest.raises(StorageRefused):
        provider.layouts.layout(w.target).check_raw_identifier(uri) if role == "raw" else provider.layouts.layout(w.target).check_text_uri(uri)
    assert recorder.sent == [], "HTTP requests sent"
    assert _Stub.received == [], "requests the stub received"
    assert recorder.credential_reads == 0 and recorder.clients == 0, "a credential was read or a client was built"


PROPERTY = settings(max_examples=1000, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow,
                                                                             HealthCheck.filter_too_much])
ACCEPTANCE = settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])


# ------------------------------------------------------------------------------------------------ the properties
@PROPERTY
@given(case=foreign_bucket_uris())
def test_a_foreign_bucket_is_refused_before_any_request(case, stub):
    assert_refused_with_zero_requests(*case, stub)


@PROPERTY
@given(case=foreign_key_uris())
def test_a_foreign_key_is_refused_before_any_request(case, stub):
    assert_refused_with_zero_requests(*case, stub)


@PROPERTY
@given(case=any_uris())
def test_any_uri_is_refused_unless_it_is_the_resolved_one(case, stub):
    w, role, uri = case
    if not valid(w, role, uri):
        assert_refused_with_zero_requests(w, role, uri, stub)


@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(w=worlds().filter(lambda w: w.kind != REGISTERED), role=st.sampled_from(ROLES))
def test_an_unknown_tenant_is_refused_even_for_its_would_be_uri(w, role, stub):
    uri = f"s3://{w.bucket(role)}/{w.prefix(role)}documents/{uuid.UUID(int=7)}/{'ab' * 32}.txt"
    assert_refused_with_zero_requests(w, role, uri, stub)


@ACCEPTANCE
@given(case=resolved_uris())
def test_the_resolved_bucket_and_a_well_formed_key_are_accepted(case, stub):
    w, uri = case
    recorder = Recorder()
    provider = adapter(w, stub, recorder)
    path = "/" + uri[len("s3://"):]
    for method, call in (("GET", lambda: provider.get_object(w.target, uri, 1024)), ("HEAD", lambda: provider.head_object(w.target, uri))):
        _Stub.received.clear()
        call()
        assert _Stub.received == [f"{method} {path}"]
    assert len(recorder.sent) == 2 and recorder.credential_reads == 1 and recorder.clients == 1
    raw = f"s3://{w.bucket('raw')}/{w.prefix('raw')}documents/{uuid.UUID(int=7)}/{'ab' * 32}.pdf"
    assert provider.layouts.layout(w.target).check_raw_identifier(raw) == (w.bucket("raw"), raw[len(f"s3://{w.bucket('raw')}/"):])
