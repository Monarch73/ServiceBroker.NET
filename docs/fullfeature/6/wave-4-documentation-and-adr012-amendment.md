# Wave 4 — Documentation & `ADR-012` Amendment

## Goal

Update repository documentation and architecture/security specifications to reflect opt-in Management API authentication, RBAC (including Feature #03 scheduled endpoints and `PayloadReader` payload-inspection RBAC), OIDC PKCE/Cookie/CSRF protection, fail-closed `ForwardedHeaders` proxy trust, and strict script-hash CSP — preserving the default `Anonymous` internal-network mode.

---

## Files to Modify

1. **`README.md` (repository root):**
   - Update the port `:5000` security description to highlight opt-in built-in Management API & WebUI authentication and RBAC alongside the default `Anonymous` internal-network mode.
   - Add a concise **Management API Auth, WebUI & RBAC** section documenting:
     - All 5 modes under `ServiceBroker:Security:Management` (`Anonymous`, `ApiKey`, `JwtBearer`, `OpenIdConnect`, `ForwardedHeaders`);
     - The RBAC matrix (`Viewer`, `Operator`, `Admin`, `PayloadReader`, always-anonymous `/health/live` & `/health/ready`, including `GET /api/v1/scheduled` and `DELETE /api/v1/scheduled/{tokenId}`);
     - `GET /api/v1/auth/me` capability discovery and `ReadOnlyMode` / `AllowAdministrativeDialogCleanup` defense-in-depth precedence;
     - Strict SHA-256 script-hash CSP and `sessionStorage`-only token storage in the embedded WebUI SPA.
2. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Document `ManagementAuthMeDto` and `ManagementCapabilitiesDto` under `ServiceBroker.Net.Management`.
3. **[`docs/spec/adr/ADR-012.md`](../../spec/adr/ADR-012.md):**
   - Add a dated **Amendment (Feature #06 — Opt-In Authentication & RBAC)** section recording that port `:5000` now supports opt-in `ApiKey`, `JwtBearer`, `OpenIdConnect`, and `ForwardedHeaders` authentication with `Viewer`/`Operator`/`Admin`/`PayloadReader` RBAC, while retaining `Anonymous` as the default for trusted internal networks (`EventId 6101` warning outside `Development`).
4. **[`docs/spec/10-security.md`](../../spec/10-security.md):**
   - Update **§3** to document all 5 Management Auth modes (`ServiceBroker:Security:Management`), RBAC policies, payload-inspection RBAC, OIDC Authorization Code + PKCE / `HttpOnly`+`SameSite=Strict` cookie / CSRF protection, fail-closed `TrustedProxies`/`TrustedNetworks` proxy allowlisting, and strict script-hash CSP.

Leave unchanged:
- `src/ServiceBroker.Net.Client/README.md`
- `src/ServiceBroker.Net.Testing/README.md`
- `src/ServiceBroker.Net.Outbox.Abstractions/README.md`
- `src/ServiceBroker.Net.EntityFrameworkCore/README.md`
- `src/ServiceBroker.Net.TestBench/README.md`

---

## Wave 4 Gate

1. Verify all 4 modified markdown files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), end with a trailing LF, have zero trailing whitespace, and have zero broken relative markdown links.
2. Run sequentially:
   - `dotnet --version` (confirm `10.x`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
