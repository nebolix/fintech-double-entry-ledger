import uuid
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator

from src.models.ledger import AccountStatus, Direction

CurrencyCode = Annotated[str, Field(pattern=r"^[A-Z]{3}$", description="ISO 4217 code")]
MinorUnits = Annotated[int, Field(gt=0, le=10**15, description="Amount in minor units")]


class AccountCreate(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    currency: CurrencyCode
    kind: str = Field(default="WALLET", pattern=r"^(WALLET|SYSTEM)$")


class AccountRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    tenant_id: str = "default"
    name: str
    currency: str
    kind: str
    status: str = "ACTIVE"
    created_at: datetime


class AccountBalance(AccountRead):
    balance: int = Field(description="Derived: SUM(credits) - SUM(debits), minor units")
    held_amount: int = Field(default=0, description="Active uncaptured holds, minor units")
    available_balance: int = Field(description="balance - held_amount, minor units")
    as_of: datetime | None = Field(
        default=None,
        description="Point-in-time timestamp used for historical balance derivation, if requested",
    )


class TransferCreate(BaseModel):
    from_account_id: uuid.UUID
    to_account_id: uuid.UUID
    amount: MinorUnits
    currency: CurrencyCode
    description: str = Field(default="", max_length=500)


class TransferRead(BaseModel):
    entry_id: uuid.UUID
    from_account_id: uuid.UUID
    to_account_id: uuid.UUID
    amount: int
    currency: str
    description: str
    created_at: datetime


class JournalLineCreate(BaseModel):
    account_id: uuid.UUID
    direction: Direction
    amount: MinorUnits


class JournalEntryCreate(BaseModel):
    currency: CurrencyCode
    description: str = Field(default="", max_length=500)
    lines: list[JournalLineCreate] = Field(min_length=2, max_length=100)


class LedgerLineRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    account_id: uuid.UUID
    direction: str
    amount: int
    currency: str


class JournalEntryRead(BaseModel):
    id: uuid.UUID
    description: str
    reverses_entry_id: uuid.UUID | None = None
    reversed_by_entry_id: uuid.UUID | None = None
    created_at: datetime
    lines: list[LedgerLineRead]


class ReversalCreate(BaseModel):
    description: str | None = Field(default=None, max_length=500)


class AccountEntryItem(BaseModel):
    line_id: int
    entry_id: uuid.UUID
    direction: str
    amount: int
    signed_amount: int
    currency: str
    description: str
    reverses_entry_id: uuid.UUID | None = None
    created_at: datetime


class AccountEntriesPage(BaseModel):
    account_id: uuid.UUID
    currency: str
    items: list[AccountEntryItem]
    next_cursor: int | None


class HoldCreate(BaseModel):
    account_id: uuid.UUID
    amount: MinorUnits
    currency: CurrencyCode
    description: str = Field(default="", max_length=500)
    expires_in_seconds: int | None = Field(default=None, ge=1, le=2_592_000)


class HoldCaptureCreate(BaseModel):
    to_account_id: uuid.UUID
    amount: MinorUnits | None = Field(
        default=None,
        description="Partial capture amount; defaults to full hold amount",
    )
    description: str | None = Field(default=None, max_length=500)


class HoldRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    account_id: uuid.UUID
    currency: str
    amount: int
    captured_amount: int
    status: str
    description: str
    capture_entry_id: uuid.UUID | None
    expires_at: datetime | None
    created_at: datetime
    settled_at: datetime | None


class BalanceCheckpointRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    account_id: uuid.UUID
    through_line_id: int
    balance: int
    created_at: datetime


class CurrencyTrialBalance(BaseModel):
    currency: str
    total_debits: int
    total_credits: int
    imbalance: int
    balanced: bool
    line_count: int
    entry_count: int
    active_holds_total: int


class TrialBalanceRead(BaseModel):
    balanced: bool
    currencies: list[CurrencyTrialBalance]


ALLOWED_API_SCOPES = frozenset({"read", "write", "admin"})


class OutboxEventRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_type: str
    aggregate_id: uuid.UUID
    payload: dict[str, object]
    status: str
    attempts: int
    next_attempt_at: datetime
    last_error: str | None
    created_at: datetime
    delivered_at: datetime | None


class OutboxEventsPage(BaseModel):
    items: list[OutboxEventRead]
    next_cursor: int | None


class DispatchSummary(BaseModel):
    claimed: int
    delivered: int
    retried: int
    dead_lettered: int


class WebhookCreate(BaseModel):
    url: str = Field(min_length=8, max_length=500, pattern=r"^https?://.+")
    event_types: list[str] = Field(default_factory=list, max_length=20)
    signing_secret: str | None = Field(default=None, min_length=16, max_length=128)


class WebhookRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    url: str
    event_types: list[str]
    is_active: bool
    created_at: datetime


class WebhookCreatedRead(WebhookRead):
    signing_secret: str


class ApiKeyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    scopes: list[str] = Field(min_length=1, max_length=3)
    tenant_id: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9_-]{0,63}$")

    @field_validator("scopes")
    @classmethod
    def _validate_scopes(cls, value: list[str]) -> list[str]:
        cleaned = sorted(set(value))
        invalid = set(cleaned) - ALLOWED_API_SCOPES
        if invalid:
            raise ValueError(f"invalid scopes: {sorted(invalid)}")
        return cleaned


class ApiKeyRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    tenant_id: str = "default"
    name: str
    key_prefix: str
    scopes: list[str]
    is_active: bool
    created_at: datetime
    revoked_at: datetime | None
    last_used_at: datetime | None


class ApiKeyCreatedRead(ApiKeyRead):
    raw_key: str


class AccountStatusUpdate(BaseModel):
    status: AccountStatus


class FxConversionCreate(BaseModel):
    from_account_id: uuid.UUID
    to_account_id: uuid.UUID
    source_amount: MinorUnits
    rate_numerator: int = Field(gt=0, le=10**12, description="Integer FX rate numerator")
    rate_denominator: int = Field(gt=0, le=10**12, description="Integer FX rate denominator")
    source_clearing_account_id: uuid.UUID | None = None
    target_clearing_account_id: uuid.UUID | None = None
    description: str = Field(default="", max_length=500)


class FxConversionRead(BaseModel):
    entry_id: uuid.UUID
    from_account_id: uuid.UUID
    to_account_id: uuid.UUID
    source_clearing_account_id: uuid.UUID
    target_clearing_account_id: uuid.UUID
    source_amount: int
    source_currency: str
    target_amount: int
    target_currency: str
    rate_numerator: int
    rate_denominator: int
    description: str
    created_at: datetime


class PruneIdempotencyResult(BaseModel):
    deleted: int
    cutoff: datetime


class ReconciliationReport(BaseModel):
    ok: bool
    entry_balance_violations: int
    negative_wallet_balances: int
    negative_available_balances: int
    checkpoint_drift_count: int
    double_reversal_count: int
    cross_tenant_violations: int = 0
    checked_at: datetime
