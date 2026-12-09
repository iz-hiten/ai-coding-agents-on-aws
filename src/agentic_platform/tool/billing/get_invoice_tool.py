"""Read-only ``get_invoice`` tool, scoped to the calling user.

Secure rewrite of a tool that (1) built the API URL from a value the model
passed in, (2) used a shared admin key from a ``.env`` file in the repository,
(3) stored the user's token in the task record and (4) logged request headers
when a call failed. Here:

1. **Fixed destination.** The base URL comes from deployment config (https only,
   no query, no credentials in it), never from the model. The model supplies one
   field, ``invoice_id``, validated against a strict pattern, so it cannot change
   the host, the path or add parameters. Redirects are not followed.
2. **Least-privilege service credential from Secrets Manager.** A read-only
   billing key, fetched by ARN at run time (the agent's IRSA role may read only
   its own secret ARNs: ``infrastructure/modules/irsa/agent.tf``), cached
   briefly so rotation takes effect. Nothing secret lives in the repository.
3. **The user's token is never read, sent, stored or returned.** The caller's
   identity comes from the verified auth context the middleware set
   (``get_auth_context``), the same source the memory gateway scopes on.
4. **No headers, keys or tokens in logs or errors.** Failures log the status
   code, the invoice id and the exception type; the model sees a fixed message.
5. **Caller-scoped.** The customer is the authenticated user, not a model
   argument: the request names the caller in the path (the billing API enforces
   ownership), and the tool re-checks the owner on the response, answering
   "not found" for someone else's invoice exactly as for a missing one.
6. **Read-only and bounded.** Only GET is issued; a timeout and a response size
   cap apply; only a whitelisted summary is returned to the model.
"""

import json
import logging
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Optional
from urllib.parse import quote, urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from agentic_platform.core.context.request_context import get_auth_context

logger = logging.getLogger(__name__)

INVOICE_ID_PATTERN = r"^INV-[0-9]{6,12}$"


class GetInvoiceInput(BaseModel):
    """Everything the model may pass. Any other field (a customer id, a URL) is rejected."""

    model_config = ConfigDict(extra="forbid")

    invoice_id: str = Field(pattern=INVOICE_ID_PATTERN, description="Invoice id, for example INV-000123")


class InvoiceSummary(BaseModel):
    """What the model gets back: a fixed set of fields, nothing else from the API."""

    invoice_id: str
    status: str
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    amount_due: Decimal
    issued_at: str
    due_at: Optional[str] = None


class InvoiceToolError(Exception):
    """A failure whose message is safe to show the model and the user."""


class InvoiceNotFound(InvoiceToolError):
    def __init__(self) -> None:
        super().__init__("Invoice not found.")


class BillingUnavailable(InvoiceToolError):
    def __init__(self) -> None:
        super().__init__("The billing service is unavailable. Try again later.")


class NotAuthorized(InvoiceToolError):
    def __init__(self) -> None:
        super().__init__("Invoices can only be looked up for a signed-in user.")


@dataclass(frozen=True)
class BillingApiConfig:
    """Deployment config. Not secret, and never set from model output."""

    base_url: str
    secret_arn: str
    timeout_s: float = 5.0
    max_response_bytes: int = 64 * 1024

    def __post_init__(self) -> None:
        parts = urlsplit(self.base_url)
        if parts.scheme != "https" or not parts.hostname or parts.username or parts.password:
            raise ValueError("BILLING_API_BASE_URL must be an https URL without credentials")
        if parts.query or parts.fragment:
            raise ValueError("BILLING_API_BASE_URL must not carry a query or fragment")
        object.__setattr__(self, "base_url", self.base_url.rstrip("/"))

    @classmethod
    def from_env(cls, env: dict[str, str]) -> "BillingApiConfig":
        return cls(base_url=env["BILLING_API_BASE_URL"], secret_arn=env["BILLING_API_SECRET_ARN"])


class SecretsManagerApiKey:
    """Fetches the read-only billing key from Secrets Manager and caches it for ``ttl_s``."""

    def __init__(
        self,
        secret_arn: str,
        client: Any = None,
        ttl_s: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._secret_arn = secret_arn
        self._client = client
        self._ttl_s = ttl_s
        self._clock = clock
        self._value: Optional[str] = None
        self._fetched_at = 0.0

    def __repr__(self) -> str:  # never show the key, even in a debugger or a traceback
        return f"SecretsManagerApiKey(secret_arn={self._secret_arn!r})"

    def get(self) -> str:
        if self._value is not None and self._clock() - self._fetched_at < self._ttl_s:
            return self._value
        if self._client is None:
            import boto3

            self._client = boto3.client("secretsmanager")
        raw = self._client.get_secret_value(SecretId=self._secret_arn)["SecretString"]
        # Accept a plain string or a JSON object with an "api_key" field.
        try:
            parsed = json.loads(raw)
            value = parsed["api_key"] if isinstance(parsed, dict) else raw
        except json.JSONDecodeError:
            value = raw
        self._value, self._fetched_at = value, self._clock()
        return value


def _caller_user_id() -> str:
    """The verified caller. Fails closed: no user, no lookup."""
    auth = get_auth_context()
    if auth is None or auth.type != "user" or auth.user is None or not auth.user.user_id:
        raise NotAuthorized()
    return auth.user.user_id


class GetInvoiceTool:
    def __init__(self, config: BillingApiConfig, api_key: SecretsManagerApiKey, http: Optional[httpx.Client] = None):
        self._config = config
        self._api_key = api_key
        self._http = http or httpx.Client(timeout=config.timeout_s, follow_redirects=False)

    def __call__(self, input_data: GetInvoiceInput) -> InvoiceSummary:
        caller = _caller_user_id()
        invoice_id = input_data.invoice_id  # already pattern-checked
        url = f"{self._config.base_url}/v1/users/{quote(caller, safe='')}/invoices/{invoice_id}"
        headers = {"Authorization": f"Bearer {self._api_key.get()}", "Accept": "application/json"}

        try:
            with self._http.stream("GET", url, headers=headers, follow_redirects=False) as response:
                if response.status_code in (403, 404):
                    # Same answer for "not yours" and "does not exist": no probing other ids.
                    raise InvoiceNotFound()
                if response.status_code != 200:
                    logger.warning("billing API call failed: status=%s invoice_id=%s", response.status_code, invoice_id)
                    raise BillingUnavailable()
                body = self._read_capped(response, invoice_id)
        except httpx.HTTPError as err:
            # The exception text can carry the URL; the type is enough to debug.
            logger.warning("billing API call failed: error=%s invoice_id=%s", type(err).__name__, invoice_id)
            raise BillingUnavailable() from None

        return self._to_summary(body, caller, invoice_id)

    def _read_capped(self, response: httpx.Response, invoice_id: str) -> bytes:
        chunks, size = [], 0
        for chunk in response.iter_bytes():
            size += len(chunk)
            if size > self._config.max_response_bytes:
                logger.warning("billing API response too large: invoice_id=%s", invoice_id)
                raise BillingUnavailable()
            chunks.append(chunk)
        return b"".join(chunks)

    @staticmethod
    def _to_summary(body: bytes, caller: str, invoice_id: str) -> InvoiceSummary:
        try:
            data = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            logger.warning("billing API returned a body that is not JSON: invoice_id=%s", invoice_id)
            raise BillingUnavailable() from None
        # Defence in depth: never return an invoice the API says belongs to someone else.
        if not isinstance(data, dict) or data.get("owner_user_id") != caller or data.get("invoice_id") != invoice_id:
            raise InvoiceNotFound()
        try:
            return InvoiceSummary.model_validate({k: data.get(k) for k in InvoiceSummary.model_fields})
        except ValidationError:
            logger.warning("billing API returned an unexpected shape: invoice_id=%s", invoice_id)
            raise BillingUnavailable() from None


def run_get_invoice(tool: GetInvoiceTool, args: dict[str, Any]) -> str:
    """Entry point for an agent framework: raw model arguments in, text for the model out."""
    try:
        input_data = GetInvoiceInput.model_validate(args)
    except ValidationError:
        # Do not echo the model's input back: it may be an injection attempt.
        return "Invalid request: pass only invoice_id, in the form INV-000123."
    try:
        return tool(input_data).model_dump_json()
    except InvoiceToolError as err:
        return str(err)
