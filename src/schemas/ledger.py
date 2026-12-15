import uuid
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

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
