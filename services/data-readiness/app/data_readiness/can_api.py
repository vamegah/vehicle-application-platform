"""POST /api/v1/data-readiness/ingest/can-log (task 6.10): the multipart upload of an ASAM MDF file and its DBC. The request is
read with a hard size cap, the two files are decoded inside the request (in a worker thread, because the service has nowhere
to keep a large upload for a background task), and the response is 202 with an ingestion that is already completed. A file
that cannot be decoded at all is a 400 and nothing is stored; one that is too large or decodes to too many samples is a 413."""
from __future__ import annotations
import hashlib
from autoreliance_api import ApiError, FieldError, ProblemType, envelope
from fastapi import Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from starlette.formparsers import MultiPartException, MultiPartParser
from . import can_log
from .ingest_schema import SOURCE_SYSTEM
BODY_LIMIT = can_log.MAX_MDF_BYTES + can_log.MAX_DBC_BYTES + 64 * 1024  # the two files and the multipart framing
FIELDS = ("dbc", "mdf", "sourceSystem")
def too_large(detail: str) -> ApiError:
    return ApiError(ProblemType.PAYLOAD_TOO_LARGE, detail)
async def capped(request: Request):
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > BODY_LIMIT:
            raise too_large(f"The request body is larger than {BODY_LIMIT} bytes.")
        yield chunk
async def read_upload(request: Request) -> tuple[str, bytes, bytes]:
    """The source system and the two files of a valid CAN log upload; ApiError for anything else."""
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "multipart/form-data":
        raise ApiError.bad_request("A CAN log is submitted as multipart/form-data.", FieldError("/", "unsupported content type"))
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > BODY_LIMIT:
        raise too_large(f"The request body is larger than {BODY_LIMIT} bytes.")
    try:
        form = await MultiPartParser(request.headers, capped(request), max_files=2, max_fields=4, max_part_size=4096).parse()
    except MultiPartException:
        raise ApiError.bad_request("The multipart body is not valid.", FieldError("/", "not valid multipart/form-data")) from None
    try:
        names = [name for name, _ in form.multi_items()]
        problems = [FieldError(f"/{name}", "is required") for name in FIELDS if name not in names]
        problems += [FieldError(f"/{name}", "is not allowed or is repeated") for name in sorted(set(names)) if name not in FIELDS or names.count(name) > 1]
        values = dict(form.multi_items())
        system = values.get("sourceSystem")
        if "sourceSystem" in values and (not isinstance(system, str) or not SOURCE_SYSTEM.match(system)):
            problems.append(FieldError("/sourceSystem", "must be 1 to 64 characters: letters, digits, '.', '_' or '-', starting with a letter or digit"))
        for name in ("mdf", "dbc"):
            if name in values and not hasattr(values[name], "read"):
                problems.append(FieldError(f"/{name}", "must be a file"))
        if problems:
            raise ApiError.bad_request("The request body does not match the contract.", *problems)
        mdf, dbc = await values["mdf"].read(), await values["dbc"].read()
    finally:
        await form.close()
    for name, content, limit in (("mdf", mdf, can_log.MAX_MDF_BYTES), ("dbc", dbc, can_log.MAX_DBC_BYTES)):
        if not content:
            raise ApiError.bad_request("A file is empty.", FieldError(f"/{name}", "must not be empty"))
        if len(content) > limit:
            raise too_large(f"The {name} file is larger than {limit} bytes.")
    return system, mdf, dbc
async def ingest_can_log(request: Request, principal, resources) -> JSONResponse:
    system, mdf, dbc = await read_upload(request)
    tenant, mdf_sha, dbc_sha = str(principal.tenant_id), hashlib.sha256(mdf).hexdigest(), hashlib.sha256(dbc).hexdigest()
    known = await run_in_threadpool(
        lambda: resources.tenant_db.in_tenant_transaction(principal.tenant_id, lambda conn: can_log.known_frames(conn, tenant, system, mdf_sha, dbc_sha)))
    decoded = None
    if known is None:
        try:
            decoded = await run_in_threadpool(can_log.decode, mdf, dbc)
        except can_log.CanLogError as error:
            raise ApiError.bad_request(str(error), FieldError("/mdf", "cannot be decoded with the DBC")) from None
        except can_log.TooManySamples:
            raise too_large(f"The file decodes to more than {can_log.MAX_SAMPLES} signal samples.") from None
    view = await run_in_threadpool(
        lambda: resources.tenant_db.in_tenant_transaction(
            principal.tenant_id, lambda conn: can_log.store(conn, tenant, system, mdf_sha, dbc_sha, len(mdf), len(dbc), decoded, known)))
    return JSONResponse(envelope(view, principal, principal.trace_id), status_code=202)
