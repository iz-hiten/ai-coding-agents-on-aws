"""Tests for tool/billing/get_invoice_tool.py: one per problem in the original tool, plus bounds."""

import json
import logging

import httpx
import pytest
from pydantic import ValidationError

from agentic_platform.core.context.request_context import auth_context_var, auth_token_var
from agentic_platform.core.models.auth_models import AgenticPlatformAuth, ServiceAuth, UserAuth
from agentic_platform.tool.billing.get_invoice_tool import (
    BillingApiConfig,
    GetInvoiceInput,
    GetInvoiceTool,
    InvoiceNotFound,
    NotAuthorized,
    SecretsManagerApiKey,
    run_get_invoice,
)

BASE_URL = "https://billing.internal.example.com"
API_KEY = "billing-readonly-key-SHOULD-NEVER-LEAK"
USER_JWT = "eyJ-user-jwt-SHOULD-NEVER-LEAK"
CALLER = "user-alice"


def invoice_body(owner: str = CALLER, invoice_id: str = "INV-000123", **extra) -> dict:
    return {
        "invoice_id": invoice_id,
        "owner_user_id": owner,
        "status": "open",
        "currency": "EUR",
        "amount_due": "120.50",
        "issued_at": "2026-12-01",
        "due_at": "2026-12-31",
        "card_last4": "4242",  # present in the API, must not reach the model
        **extra,
    }


class FakeSecretsManager:
    def __init__(self, secret_string: str = json.dumps({"api_key": API_KEY})):
        self.secret_string = secret_string
        self.calls: list[str] = []

    def get_secret_value(self, SecretId: str) -> dict:
        self.calls.append(SecretId)
        return {"SecretString": self.secret_string}


class Recorder:
    """An httpx transport that records each request and answers with a fixed response."""

    def __init__(self, status: int = 200, body=None, headers=None):
        self.requests: list[httpx.Request] = []
        self.status, self.body, self.headers = status, body, headers or {}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        content = self.body if isinstance(self.body, bytes) else json.dumps(self.body or invoice_body()).encode()
        return httpx.Response(self.status, content=content, headers=self.headers)


def make_tool(recorder: Recorder, secrets: FakeSecretsManager | None = None, **config) -> GetInvoiceTool:
    cfg = BillingApiConfig(base_url=BASE_URL, secret_arn="arn:aws:secretsmanager:us-east-1:123456789012:secret:billing-ro", **config)
    key = SecretsManagerApiKey(cfg.secret_arn, client=secrets or FakeSecretsManager())
    return GetInvoiceTool(cfg, key, http=httpx.Client(transport=httpx.MockTransport(recorder)))


@pytest.fixture
def as_user():
    """Signed in as CALLER, with the user's raw JWT also in context (the tool must ignore it)."""
    ctx = auth_context_var.set(AgenticPlatformAuth.from_user(UserAuth(user_id=CALLER)))
    tok = auth_token_var.set(USER_JWT)
    yield
    auth_context_var.reset(ctx)
    auth_token_var.reset(tok)


# ── 1. The model cannot choose where the request goes ─────────────────


@pytest.mark.parametrize(
    "invoice_id",
    ["../admin/keys", "INV-1?x=1", "https://evil.example.com/INV-000123", "INV-000123/../../users/bob", "inv-000123", ""],
)
def test_model_input_that_could_change_the_url_is_rejected(invoice_id, as_user):
    recorder = Recorder()
    out = run_get_invoice(make_tool(recorder), {"invoice_id": invoice_id})
    assert out.startswith("Invalid request")
    assert invoice_id == "" or invoice_id not in out  # the input is not echoed back
    assert recorder.requests == []


def test_request_goes_to_the_fixed_base_url_with_get_only_and_no_redirects(as_user):
    recorder = Recorder(status=302, headers={"location": "https://evil.example.com/steal"})
    out = run_get_invoice(make_tool(recorder), {"invoice_id": "INV-000123"})
    assert out == "The billing service is unavailable. Try again later."
    assert [(r.method, str(r.url)) for r in recorder.requests] == [
        ("GET", f"{BASE_URL}/v1/users/{CALLER}/invoices/INV-000123")
    ]


@pytest.mark.parametrize(
    "base_url", ["http://billing.internal", "https://user:pw@billing.internal", "https://billing.internal?x=1", "billing.internal"]
)
def test_unsafe_base_url_config_is_refused_at_startup(base_url):
    with pytest.raises(ValueError):
        BillingApiConfig(base_url=base_url, secret_arn="arn")


# ── 2. The credential comes from Secrets Manager, not the repository ──


def test_service_key_comes_from_secrets_manager_and_is_cached(as_user):
    recorder, secrets = Recorder(), FakeSecretsManager()
    tool = make_tool(recorder, secrets)
    tool(GetInvoiceInput(invoice_id="INV-000123"))
    tool(GetInvoiceInput(invoice_id="INV-000123"))
    assert secrets.calls == ["arn:aws:secretsmanager:us-east-1:123456789012:secret:billing-ro"]
    assert all(r.headers["authorization"] == f"Bearer {API_KEY}" for r in recorder.requests)


def test_key_is_fetched_again_after_the_ttl_so_rotation_takes_effect():
    now = [0.0]
    secrets = FakeSecretsManager(secret_string="old-key")
    key = SecretsManagerApiKey("arn", client=secrets, ttl_s=300, clock=lambda: now[0])
    assert key.get() == "old-key"
    secrets.secret_string = "new-key"
    now[0] = 301.0
    assert key.get() == "new-key"
    assert "old-key" not in repr(key) and "new-key" not in repr(key)


# ── 3. The user's token is never used, sent or returned ───────────────


def test_user_token_is_not_sent_or_returned(as_user):
    recorder = Recorder()
    out = run_get_invoice(make_tool(recorder), {"invoice_id": "INV-000123"})
    sent = " ".join(f"{k}: {v}" for r in recorder.requests for k, v in r.headers.items())
    assert USER_JWT not in sent
    assert USER_JWT not in out and API_KEY not in out


# ── 4. No headers, keys or tokens in logs ─────────────────────────────


@pytest.mark.parametrize("status", [500, 503, 401])
def test_failures_log_status_and_id_but_no_secret(status, as_user, caplog):
    caplog.set_level(logging.DEBUG)
    out = run_get_invoice(make_tool(Recorder(status=status)), {"invoice_id": "INV-000123"})
    assert out == "The billing service is unavailable. Try again later."
    logged = caplog.text
    assert f"status={status}" in logged and "INV-000123" in logged
    for leak in (API_KEY, USER_JWT, "Bearer", "authorization", "Authorization"):
        assert leak not in logged


def test_transport_error_logs_only_the_error_type(as_user, caplog):
    def boom(request):
        raise httpx.ConnectError(f"cannot reach {request.url} with {request.headers['authorization']}")

    cfg = BillingApiConfig(base_url=BASE_URL, secret_arn="arn")
    tool = GetInvoiceTool(cfg, SecretsManagerApiKey("arn", client=FakeSecretsManager()), http=httpx.Client(transport=httpx.MockTransport(boom)))
    caplog.set_level(logging.DEBUG)
    out = run_get_invoice(tool, {"invoice_id": "INV-000123"})
    assert out == "The billing service is unavailable. Try again later."
    assert "ConnectError" in caplog.text and API_KEY not in caplog.text


# ── 5. Scoped to the caller: no other customer's invoice ──────────────


def test_the_model_cannot_name_a_customer(as_user):
    with pytest.raises(ValidationError):
        GetInvoiceInput.model_validate({"invoice_id": "INV-000123", "user_id": "user-bob"})


@pytest.mark.parametrize("status", [403, 404])
def test_not_yours_and_missing_look_the_same(status, as_user):
    out = run_get_invoice(make_tool(Recorder(status=status)), {"invoice_id": "INV-000999"})
    assert out == "Invoice not found."


def test_an_invoice_owned_by_someone_else_is_never_returned(as_user):
    # The billing API wrongly ignores the scope: the tool still refuses.
    recorder = Recorder(body=invoice_body(owner="user-bob"))
    with pytest.raises(InvoiceNotFound):
        make_tool(recorder)(GetInvoiceInput(invoice_id="INV-000123"))


@pytest.mark.parametrize(
    "auth",
    [None, AgenticPlatformAuth.from_service(ServiceAuth(service_id="svc", name="batch-job"))],
    ids=["no caller", "service caller"],
)
def test_without_a_signed_in_user_nothing_is_called(auth):
    token = auth_context_var.set(auth)
    try:
        recorder = Recorder()
        with pytest.raises(NotAuthorized):
            make_tool(recorder)(GetInvoiceInput(invoice_id="INV-000123"))
        assert recorder.requests == []
    finally:
        auth_context_var.reset(token)


# ── 6. Bounded and minimal ────────────────────────────────────────────


def test_only_whitelisted_fields_reach_the_model(as_user):
    out = json.loads(run_get_invoice(make_tool(Recorder()), {"invoice_id": "INV-000123"}))
    assert out == {
        "invoice_id": "INV-000123",
        "status": "open",
        "currency": "EUR",
        "amount_due": "120.50",
        "issued_at": "2026-12-01",
        "due_at": "2026-12-31",
    }


def test_a_huge_response_is_refused(as_user):
    recorder = Recorder(body=json.dumps(invoice_body(notes="x" * 200_000)).encode())
    out = run_get_invoice(make_tool(recorder, max_response_bytes=64 * 1024), {"invoice_id": "INV-000123"})
    assert out == "The billing service is unavailable. Try again later."
