# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `2.x` | Yes |
| `< 2.0` | No |

## Reporting a Vulnerability

Please report suspected security vulnerabilities privately via email to
**dowlethalsahatow@gmail.com** or through GitHub Private Vulnerability Reporting.
Do **not** open a public issue containing exploit details or live credentials.

You can expect an acknowledgment within **48 hours** and a remediation plan within
**7 days** for confirmed issues.

## Built-in Security Controls

- **Append-only ledger integrity**: Database triggers reject `UPDATE` and `DELETE`
  on posted ledger tables; deferred constraint triggers verify balanced entries at commit.
- **Multi-tenant isolation**: `X-Tenant-ID` scoping backed by PostgreSQL
  `FORCE ROW LEVEL SECURITY` policies (migration `0006`).
- **Scoped authentication**: Opt-in SHA-256 hashed API keys (`read`, `write`, `admin`)
  bound to tenant context with constant-time digest checks.
- **Webhook SSRF & secret protection**: DNS/IP validation rejects private, loopback,
  and metadata targets; redirects are disabled; optional Encrypt-then-MAC (`enc:v1:...`)
  encryption protects signing secrets at rest.
- **CSV formula neutralization & request limits**: Statement exports neutralize leading
  formula characters (`=`, `+`, `-`, `@`); middleware enforces security headers,
  `MAX_REQUEST_BODY_BYTES`, and token-bucket rate limiting.
- **Supply chain hygiene**: Least-privilege GitHub Actions permissions, SHA-pinned
  third-party actions, Dependabot weekly updates, CodeQL, and OpenSSF Scorecard.
