"""FastAPI entrypoint of the data-readiness bounded context.
Run with: uvicorn app.data_readiness.main:app
The health probe is open (internal, not routed by the gateway) and needs nothing else. Every other route needs a
verified Internal_Principal (task 6.7a): the tenancy middleware rejects a request without one, and a bare X-Tenant-Id
is never accepted in its place. Resources (Vault, PostgreSQL, the broker) are created on first use (runtime.py)."""
from __future__ import annotations
import logging
from typing import Callable, Literal
from autoreliance_api import ApiError
from autoreliance_api.fastapi_handlers import install, problem_response
from autoreliance_tenancy import PrincipalMiddleware, Rejection, context
from fastapi import FastAPI, Request
from pydantic import BaseModel
from . import api, runtime
CONTEXT = "data-readiness"
HEALTH_PATH = "/api/v1/data-readiness/health"
LOG = logging.getLogger(__name__)
class Health(BaseModel):
    """Body of the contracted Health schema (contracts/openapi/common/components.yaml)."""
    status: Literal["up"]
    context: str
class LazyVerifier:
    """Defers the creation of the Vault-backed verifier to the first request that needs it."""
    def __init__(self, provider: Callable[[], runtime.Runtime]):
        self._provider = provider
    def verify(self, token, audience):
        return self._provider().verifier.verify(token, audience)
def _trace_id() -> str | None:
    principal = context.current()
    return getattr(principal, "trace_id", None)
def _rejected(rejection: Rejection) -> None:
    LOG.warning("request rejected: %s (%s) on %s", rejection.kind, rejection.reason, rejection.route)
def create_app(provider: Callable[[], runtime.Runtime] | None = None) -> FastAPI:
    provider = provider or runtime.default
    application = FastAPI(title="AutoReliance AI data-readiness", version="0.1.0", openapi_url=None, docs_url=None, redoc_url=None)
    @application.get(HEALTH_PATH, response_model=Health, operation_id="dataReadinessHealth")
    def health() -> Health:
        """Internal liveness probe (x-internal-only, not routed by the gateway). Depends on no other context."""
        return Health(status="up", context=CONTEXT)
    api.register(application, provider)
    install(application, _trace_id)
    async def problem(_request: Request, error: ApiError):
        return problem_response(error, _trace_id())
    application.add_exception_handler(ApiError, problem)
    application.add_middleware(PrincipalMiddleware, verifier=LazyVerifier(provider), audience=CONTEXT, open_paths=(HEALTH_PATH,),
                               listener=_rejected)
    return application
app = create_app()
