# Wave 7 — Packaging Audit, Full Deterministic Gate & Parallel Dual Review

## Goal

Perform final Release build, package-validation (`<EnablePackageValidation>true</EnablePackageValidation>`) audit across all 5 packable NuGet packages, LF/XML-doc/README hygiene checks, full unit + Kestrel E2E + SQL Server integration tests, and parallel independent read-only dual review before closing Feature #04.

---

## Step 1 — Deterministic Quality, Packaging & Hygiene Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.md`, `.html`, `.props`, and `.csproj` files are UTF-8 without BOM, LF (`\n`, zero CRLF), and end with a trailing LF.
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)` — enforces `GenerateDocumentationFile=true` XML doc completeness and `TreatWarningsAsErrors=true`).
5. Pack all 5 packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (delete after inspection), using `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` for the two outbox packages:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   Inspect every `.nupkg` / `.nuspec` (`<dependency id="..." />` elements specifically) for:
   - `README.md` and XML docs bundled;
   - Zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`, and zero `Microsoft.AspNetCore.Authentication.*` in `Abstractions`/`Client`/`Testing`/`Outbox.Abstractions`/`EntityFrameworkCore`).
6. Run `dotnet test --configuration Release --no-build --filter TestCategory=Unit` (includes `ArchitectureGuardTests` and `GrpcSecurityKestrelE2ETests`).
7. If Docker is available, run real SQL Server integration tests (`GrpcSecuritySqlIntegrationTests`, `MessageSchedulingIntegrationTests`, `Phase11ManagementIntegrationTests`, `Phase12ProductionReadinessIntegrationTests`).

---

## Step 2 — Parallel Independent Dual Read-Only Review

Launch in parallel (both read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-16`, C# 14 / .NET 10 standards, constant-time API key comparison (no early exit), linear-time ReDoS-free glob matching, all 9 gRPC RPCs + `DeliveryAck` downstream ACL checks (including envelope fallback & ALL-URN check), rollback + zero-poison-corruption unwind path, Kestrel `:5001`-only TLS/mTLS + `:5000` isolation, `CallCredentials` token rotation & `ConfigureGrpcChannel` precedence, secret redaction (zero leakage in errors/logs/WebUI), bounded-cardinality OTel tags, and test determinism.
- **`dotnet-clean-reviewer`:** Verify SOLID principles, DRY (`SensitiveDataRedactor.IsSensitiveHeaderName` reused by `ManagementHeaderSanitizer`, shared `GrpcRpcExceptionMapper`, reusable Feature #06 credential/JWT option models), `ServiceBroker.Net.Service.Security` DAG cleanliness, zero ASP.NET Core/gRPC leakage into `Broker`, `IConfigureNamedOptions<T>` (zero `BuildServiceProvider()`), DI lifetimes, and maintainability.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers sign off with **`0` Blocker, `0` Major**.

---

## Step 3 — Status Closure

1. Update `docs/fullfeature/4/README.md` status from `Draft` to `Implemented`.
2. Tag `docs/fullfeature/04-grpc-auth-and-endpoint-acls.md` with `[DONE]` and add the `Status` row (matching Features #01–#03).
3. Update `docs/fullfeature/README.md` row `#04` status from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill artifacts (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) and zero temp folders (`artifacts/pack-check`).
5. Do **not** run `git commit` automatically; provide a concise one-line suggested commit message to the user.
