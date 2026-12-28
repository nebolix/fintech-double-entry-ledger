"""Shared domain exception hierarchy for the ledger API."""


class LedgerError(Exception):
    status_code = 400
    code = "ledger_error"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class Unauthorized(LedgerError):
    status_code = 401
    code = "unauthorized"


class InvalidTenant(LedgerError):
    status_code = 400
    code = "invalid_tenant"


class Forbidden(LedgerError):
    status_code = 403
    code = "forbidden"


class AccountNotFound(LedgerError):
    status_code = 404
    code = "account_not_found"


class EntryNotFound(LedgerError):
    status_code = 404
    code = "entry_not_found"


class HoldNotFound(LedgerError):
    status_code = 404
    code = "hold_not_found"


class WebhookNotFound(LedgerError):
    status_code = 404
    code = "webhook_not_found"


class ApiKeyNotFound(LedgerError):
    status_code = 404
    code = "api_key_not_found"


class EntryAlreadyReversed(LedgerError):
    status_code = 409
    code = "entry_already_reversed"


class HoldNotActive(LedgerError):
    status_code = 409
    code = "hold_not_active"


class HoldExpired(LedgerError):
    status_code = 409
    code = "hold_expired"


class AccountFrozen(LedgerError):
    status_code = 409
    code = "account_frozen"


class AccountClosed(LedgerError):
    status_code = 409
    code = "account_closed"


class InvalidTransfer(LedgerError):
    status_code = 422
    code = "invalid_transfer"


class InsufficientFunds(LedgerError):
    status_code = 422
    code = "insufficient_funds"


class IdempotencyKeyReuse(LedgerError):
    status_code = 422
    code = "idempotency_key_reuse"


class InvalidWebhookUrl(LedgerError):
    status_code = 422
    code = "invalid_webhook_url"
