# Wave 6 — Packaging Audit, Full Verification Gate & Independent Dual Review

## Goal

Audit XML documentation and Wave 4's package `README.md` files inside the packed archives, verify all 5 packable packages in Release mode, pass parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off with zero Blocker/Major findings, and update the roadmap status for Feature #2.

---

## Steps

### 1. XML Doc & `README.md` Packaging Audit
- Confirm Wave 4's `src/ServiceBroker.Net.Outbox.Abstractions/README.md` and `src/ServiceBroker.Net.EntityFrameworkCore/README.md` accurately match the final public API surface and tests.
- Confirm zero `CS1591` warnings on all `public` types/members under `TreatWarningsAsErrors=true`.

### 2. Full Deterministic `.NET 10` Gate (Run Sequentially)
1. `dotnet --version` (confirm `10.x`)
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`)
4. Pack all 5 packable packages into a temp directory (`artifacts/pack-check`, deleted after inspection):
   - `ServiceBroker.Net.Abstractions`
   - `ServiceBroker.Net.Client`
   - `ServiceBroker.Net.Testing`
   - `ServiceBroker.Net.Outbox.Abstractions` (`-p:OutboxMinVerVersionOverride=1.0.0-preview.1`)
   - `ServiceBroker.Net.EntityFrameworkCore` (`-p:OutboxMinVerVersionOverride=1.0.0-preview.1`)
5. Inspect generated `.nupkg` / `.nuspec` archives:
   - Confirm `README.md` and `lib/net10.0/<PackageId>.xml` exist in both new packages.
   - Confirm `ServiceBroker.Net.Outbox.Abstractions.nuspec` has zero EF Core, SQL, gRPC, Client, `MinVer`, or `Roslynator` dependencies.
   - Confirm `ServiceBroker.Net.EntityFrameworkCore.nuspec` has zero `Microsoft.Data.SqlClient`, `Npgsql`, `Microsoft.Data.Sqlite`, `ServiceBroker.Net.Service`, `ServiceBroker.Net.TestBench`, `MinVer`, or `Roslynator` dependencies.
   - Confirm `ServiceBroker.Net.Abstractions.nuspec` and `ServiceBroker.Net.Client.nuspec` remain free of EF Core and `SqlClient`.
6. Verify LF line endings (`\n`, zero CRLF, trailing LF) across all newly added/edited `.cs`, `.csproj`, `.md`, and `.props` files (preserving `*.sln`/`*.bat`/`*.cmd`).
7. Run Release tests:
   - `dotnet test --configuration Release --no-build --filter TestCategory=Unit`
   - `dotnet test --configuration Release --no-build --filter TestCategory=Integration` (when Docker is running)

### 3. Parallel Independent Read-Only Reviews
Launch both subagents in parallel (`EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-14`, C# 14 / .NET 10 standards, concurrency/locking/tx correctness, `TimeProvider` usage, `CancellationToken` propagation, SQL parameterization, `LastError` redaction, binary compatibility, and test determinism.
- **`dotnet-clean-reviewer`:** Verify Clean Architecture boundaries, `ServiceBroker.Net.Client` seam minimalism, `Outbox.Abstractions` purity, `EntityFrameworkCore` namespace DAG, SOLID/cohesion, naming, and cognitive complexity.

If either reviewer returns `CHANGES_REQUESTED`, run sequential fix round(s) via `dotnet-implementer` (`Workspace: "inherit"`), re-run the deterministic gate, and re-review (max 3 rounds) until both return **`PASS`** (`0` Blocker, `0` Major).

### 4. Roadmap Sign-Off & Commit Guidance
- Tag `docs/fullfeature/02-transactional-outbox-and-inbox.md` as done and update Feature `02` status in `docs/fullfeature/README.md` to **Done**.
- Do **not** run `git commit` automatically; provide a concise one-line suggested commit message to the user.
