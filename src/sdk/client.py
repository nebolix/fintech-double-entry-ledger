"""Typed asynchronous Python SDK for the Double-Entry FinTech Ledger API."""

import uuid
from datetime import datetime
from types import TracebackType
from typing import Any

import httpx

from src.models.ledger import AccountStatus
from src.schemas.ledger import (
    AccountBalance,
    AccountEntriesPage,
    AccountRead,
    ApiKeyCreatedRead,
    BalanceCheckpointRead,
    FxConversionRead,
    HoldRead,
    JournalEntryRead,
    OutboxEventsPage,
    PruneIdempotencyResult,
    TransferRead,
    TrialBalanceRead,
    WebhookCreatedRead,
)


class LedgerAPIError(Exception):
    """Raised when the ledger API returns a non-2xx HTTP status."""

    def __init__(self, status_code: int, error: str, detail: str) -> None:
        super().__init__(f"HTTP {status_code} {error}: {detail}")
        self.status_code = status_code
        self.error = error
        self.detail = detail


class LedgerClient:
    """Async HTTP client wrapping the Double-Entry Ledger API with typed Pydantic models."""

    def __init__(
        self,
        base_url: str = "http://localhost:8000",
        *,
        api_key: str | None = None,
        tenant_id: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 10.0,
    ) -> None:
        headers: dict[str, str] = {}
        if api_key is not None:
            headers["X-API-Key"] = api_key
        if tenant_id is not None:
            headers["X-Tenant-ID"] = tenant_id
        self._client = httpx.AsyncClient(
            base_url=base_url,
            headers=headers,
            transport=transport,
            timeout=timeout,
        )

    async def __aenter__(self) -> "LedgerClient":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        require_idempotency: bool = False,
    ) -> Any:
        headers: dict[str, str] = {}
        if require_idempotency:
            headers["Idempotency-Key"] = idempotency_key or str(uuid.uuid4())
        elif idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        response = await self._client.request(
            method,
            path,
            json=json,
            params=params,
            headers=headers,
        )
        if response.status_code >= 400:
            error_code = "http_error"
            detail = response.text
            try:
                body = response.json()
                if isinstance(body, dict):
                    error_code = str(body.get("error", error_code))
                    detail = str(body.get("detail", detail))
            except ValueError:
                pass
            raise LedgerAPIError(response.status_code, error_code, detail)
        return response.json()

    async def health(self) -> dict[str, str]:
        data = await self._request("GET", "/health")
        return {str(k): str(v) for k, v in dict(data).items()}

    async def create_account(
        self,
        name: str,
        currency: str,
        kind: str = "WALLET",
    ) -> AccountRead:
        data = await self._request(
            "POST",
            "/api/v1/accounts",
            json={"name": name, "currency": currency, "kind": kind},
        )
        return AccountRead.model_validate(data)

    async def list_accounts(
        self,
        *,
        limit: int = 50,
        currency: str | None = None,
        kind: str | None = None,
        status: str | None = None,
    ) -> list[AccountBalance]:
        params: dict[str, Any] = {"limit": limit}
        if currency is not None:
            params["currency"] = currency
        if kind is not None:
            params["kind"] = kind
        if status is not None:
            params["status"] = status
        data = await self._request("GET", "/api/v1/accounts", params=params)
        return [AccountBalance.model_validate(item) for item in data]

    async def get_account(
        self,
        account_id: uuid.UUID | str,
        *,
        as_of: datetime | None = None,
    ) -> AccountBalance:
        params: dict[str, Any] | None = None
        if as_of is not None:
            params = {"as_of": as_of.isoformat()}
        data = await self._request("GET", f"/api/v1/accounts/{account_id}", params=params)
        return AccountBalance.model_validate(data)

    async def export_statement_csv(
        self,
        account_id: uuid.UUID | str,
        *,
        from_ts: datetime | None = None,
        to_ts: datetime | None = None,
        limit: int = 10_000,
    ) -> str:
        params: dict[str, Any] = {"limit": limit}
        if from_ts is not None:
            params["from"] = from_ts.isoformat()
        if to_ts is not None:
            params["to"] = to_ts.isoformat()
        response = await self._client.get(
            f"/api/v1/accounts/{account_id}/statement.csv",
            params=params,
        )
        if response.status_code >= 400:
            error_code = "http_error"
            detail = response.text
            try:
                body = response.json()
                if isinstance(body, dict):
                    error_code = str(body.get("error", error_code))
                    detail = str(body.get("detail", detail))
            except ValueError:
                pass
            raise LedgerAPIError(response.status_code, error_code, detail)
        return response.text

    async def update_account_status(
        self,
        account_id: uuid.UUID | str,
        status: AccountStatus | str,
    ) -> AccountRead:
        status_val = status.value if isinstance(status, AccountStatus) else status
        data = await self._request(
            "PATCH",
            f"/api/v1/accounts/{account_id}/status",
            json={"status": status_val},
        )
        return AccountRead.model_validate(data)

    async def list_account_entries(
        self,
        account_id: uuid.UUID | str,
        *,
        limit: int = 50,
        cursor: int | None = None,
    ) -> AccountEntriesPage:
        params: dict[str, Any] = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        data = await self._request("GET", f"/api/v1/accounts/{account_id}/entries", params=params)
        return AccountEntriesPage.model_validate(data)

    async def create_checkpoint(self, account_id: uuid.UUID | str) -> BalanceCheckpointRead:
        data = await self._request("POST", f"/api/v1/accounts/{account_id}/checkpoints")
        return BalanceCheckpointRead.model_validate(data)

    async def list_checkpoints(
        self,
        account_id: uuid.UUID | str,
        *,
        limit: int = 20,
    ) -> list[BalanceCheckpointRead]:
        data = await self._request(
            "GET",
            f"/api/v1/accounts/{account_id}/checkpoints",
            params={"limit": limit},
        )
        return [BalanceCheckpointRead.model_validate(item) for item in data]

    async def create_transfer(
        self,
        from_account_id: uuid.UUID | str,
        to_account_id: uuid.UUID | str,
        amount: int,
        currency: str,
        *,
        description: str = "",
        idempotency_key: str | None = None,
    ) -> TransferRead:
        data = await self._request(
            "POST",
            "/api/v1/transfers",
            json={
                "from_account_id": str(from_account_id),
                "to_account_id": str(to_account_id),
                "amount": amount,
                "currency": currency,
                "description": description,
            },
            idempotency_key=idempotency_key,
            require_idempotency=True,
        )
        return TransferRead.model_validate(data)

    async def create_journal_entry(
        self,
        currency: str,
        lines: list[dict[str, Any]],
        *,
        description: str = "",
        idempotency_key: str | None = None,
    ) -> JournalEntryRead:
        data = await self._request(
            "POST",
            "/api/v1/journal-entries",
            json={"currency": currency, "description": description, "lines": lines},
            idempotency_key=idempotency_key,
            require_idempotency=True,
        )
        return JournalEntryRead.model_validate(data)

    async def get_journal_entry(self, entry_id: uuid.UUID | str) -> JournalEntryRead:
        data = await self._request("GET", f"/api/v1/journal-entries/{entry_id}")
        return JournalEntryRead.model_validate(data)

    async def reverse_journal_entry(
        self,
        entry_id: uuid.UUID | str,
        *,
        description: str | None = None,
        idempotency_key: str | None = None,
    ) -> JournalEntryRead:
        body = {"description": description} if description is not None else {}
        data = await self._request(
            "POST",
            f"/api/v1/journal-entries/{entry_id}/reverse",
            json=body,
            idempotency_key=idempotency_key,
            require_idempotency=True,
        )
        return JournalEntryRead.model_validate(data)

    async def create_hold(
        self,
        account_id: uuid.UUID | str,
        amount: int,
        currency: str,
        *,
        description: str = "",
        expires_in_seconds: int | None = None,
        idempotency_key: str | None = None,
    ) -> HoldRead:
        payload: dict[str, Any] = {
            "account_id": str(account_id),
            "amount": amount,
            "currency": currency,
            "description": description,
        }
        if expires_in_seconds is not None:
            payload["expires_in_seconds"] = expires_in_seconds
        data = await self._request(
            "POST",
            "/api/v1/holds",
            json=payload,
            idempotency_key=idempotency_key,
            require_idempotency=True,
        )
        return HoldRead.model_validate(data)

    async def get_hold(self, hold_id: uuid.UUID | str) -> HoldRead:
        data = await self._request("GET", f"/api/v1/holds/{hold_id}")
        return HoldRead.model_validate(data)

    async def capture_hold(
        self,
        hold_id: uuid.UUID | str,
        to_account_id: uuid.UUID | str,
        *,
        amount: int | None = None,
        description: str | None = None,
        idempotency_key: str | None = None,
    ) -> HoldRead:
        payload: dict[str, Any] = {"to_account_id": str(to_account_id)}
        if amount is not None:
            payload["amount"] = amount
        if description is not None:
            payload["description"] = description
        data = await self._request(
            "POST",
            f"/api/v1/holds/{hold_id}/capture",
            json=payload,
            idempotency_key=idempotency_key,
            require_idempotency=True,
        )
        return HoldRead.model_validate(data)

    async def void_hold(
        self,
        hold_id: uuid.UUID | str,
        *,
        idempotency_key: str | None = None,
    ) -> HoldRead:
        data = await self._request(
            "POST",
            f"/api/v1/holds/{hold_id}/void",
            idempotency_key=idempotency_key,
            require_idempotency=True,
        )
        return HoldRead.model_validate(data)

    async def convert_fx(
        self,
        from_account_id: uuid.UUID | str,
        to_account_id: uuid.UUID | str,
        source_amount: int,
        rate_numerator: int,
        rate_denominator: int,
        *,
        description: str = "",
        idempotency_key: str | None = None,
    ) -> FxConversionRead:
        data = await self._request(
            "POST",
            "/api/v1/fx/conversions",
            json={
                "from_account_id": str(from_account_id),
                "to_account_id": str(to_account_id),
                "source_amount": source_amount,
                "rate_numerator": rate_numerator,
                "rate_denominator": rate_denominator,
                "description": description,
            },
            idempotency_key=idempotency_key,
            require_idempotency=True,
        )
        return FxConversionRead.model_validate(data)

    async def get_trial_balance(self) -> TrialBalanceRead:
        data = await self._request("GET", "/api/v1/ledger/trial-balance")
        return TrialBalanceRead.model_validate(data)

    async def list_events(
        self,
        *,
        limit: int = 50,
        cursor: int | None = None,
        status: str | None = None,
        event_type: str | None = None,
    ) -> OutboxEventsPage:
        params: dict[str, Any] = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        if status is not None:
            params["status"] = status
        if event_type is not None:
            params["event_type"] = event_type
        data = await self._request("GET", "/api/v1/events", params=params)
        return OutboxEventsPage.model_validate(data)

    async def create_webhook(
        self,
        url: str,
        event_types: list[str] | None = None,
    ) -> WebhookCreatedRead:
        data = await self._request(
            "POST",
            "/api/v1/webhooks",
            json={"url": url, "event_types": event_types or []},
        )
        return WebhookCreatedRead.model_validate(data)

    async def create_api_key(self, name: str, scopes: list[str]) -> ApiKeyCreatedRead:
        data = await self._request(
            "POST",
            "/api/v1/api-keys",
            json={"name": name, "scopes": scopes},
        )
        return ApiKeyCreatedRead.model_validate(data)

    async def prune_idempotency_keys(
        self,
        *,
        older_than_hours: int = 24,
    ) -> PruneIdempotencyResult:
        data = await self._request(
            "POST",
            "/api/v1/ledger/maintenance/prune-idempotency-keys",
            params={"older_than_hours": older_than_hours},
        )
        return PruneIdempotencyResult.model_validate(data)
