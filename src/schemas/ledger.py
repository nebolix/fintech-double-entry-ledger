import uuid
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from src.models.ledger import Direction

CurrencyCode = Annotated[str, Field(pattern=r"^[A-Z]{3}$", description="ISO 4217 code")]
MinorUnits = Annotated[int, Field(gt=0, le=10**15, description="Amount in minor units")]


class AccountCreate(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    currency: CurrencyCode
    kind: str = Field(default="WALLET", pattern=r"^(WALLET|SYSTEM)$")


class AccountRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    currency: str
    kind: str
    created_at: datetime


class AccountBalance(AccountRead):
    balance: int = Field(description="Derived: SUM(credits) - SUM(debits), minor units")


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
