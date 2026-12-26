# Wave 5 — Release Gate, 7-Package Audit & Parallel Dual Review

## Goal
Run the complete `.NET 10` Release quality gate, inspect all **7** packable NuGet `.nupkg` artifacts, verify standalone `samples/ServiceBroker.Net.Aspire`, validate release scripts and workflows, obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #21.

## Step 1 — Deterministic `.NET 10` Release Gate & 7-Package Audit
1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet restore ServiceBroker.Net.slnx` and confirm **zero** `NU1903` warnings.
3. Run `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`.
4. Run `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Pack all **7** packable libraries in `Release` (`--no-build`) into temporary `artifacts/pack-check` (delete immediately after inspection):
   - `ServiceBroker.Net.Abstractions`
   - `ServiceBroker.Net.Client`
   - `ServiceBroker.Net.Testing`
   - `ServiceBroker.Net.Outbox.Abstractions`
   - `ServiceBroker.Net.Sagas`
   - `ServiceBroker.Net.EntityFrameworkCore`
   - `ServiceBroker.Net.Aspire.Hosting`
   Verify:
   - All 6 existing core packages contain **zero** `Aspire.*` or `ServiceBroker.Net.Aspire.*` dependencies in their `.nuspec`.
   - `ServiceBroker.Net.Aspire.Hosting` bundles `README.md` (with NuGet-safe absolute URLs), `lib/net10.0/ServiceBroker.Net.Aspire.Hosting.xml`, trademark-free `<tags>`, required `Aspire.Hosting` + `Aspire.Hosting.SqlServer`, and **zero** forbidden dependencies (`Aspire.Hosting.AppHost`, `Aspire.Hosting.Testing`, `ServiceBroker.Net.*`, `Microsoft.Data.SqlClient`, `Microsoft.EntityFrameworkCore*`, `Grpc.*`, `MinVer`, `Roslynator*`).
6. Run both unit test suites:
   - `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --blame-hang-timeout 60s --filter TestCategory=Unit --verbosity normal` (confirming `ArchitectureGuardTests` and `ServiceBrokerClientOptionsConfigurationExtensionsTests` pass).
   - `dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests --configuration Release --no-build --blame-hang-timeout 60s --filter TestCategory=Unit --verbosity normal`.

## Step 2 — Sample, Workflow, Script & Hygiene Validation
1. **Standalone Aspire Sample:** `dotnet build samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`, zero `NU1903`).
2. **Release Scripts:**
   - Parse `scripts/New-ReleaseTags.ps1` and `scripts/Update-ReleaseReferences.ps1` with `[System.Management.Automation.Language.Parser]::ParseFile(...)`.
   - Run `-WhatIf` dry-runs on both scripts confirming 7 tags (with `aspire/v*` in Tier 2) and clean `ServiceBrokerContainerImageTags.DefaultTag` matching.
3. **GitHub Workflows:** Validate YAML syntax and 40-char SHA pinning on `.github/workflows/publish-aspire-nuget.yml` and `.github/workflows/ci.yml`.
4. **Trademark, Link & Encoding Audit:** Confirm zero third-party trademarks, zero broken relative links, pure UTF-8 without BOM, LF (`\n`, zero CRLF), and single trailing LF across all created/modified files.

## Step 3 — Parallel Independent Dual Read-Only Review
Launch in parallel (both strictly read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-16`, `.NET 10` / C# 14 standards (`field`, file-scoped namespaces, `RCS1060`, full XML docs, guard clauses), zero core dependency leakage, SQL `ENABLE_BROKER` escaping & custom-script preservation, SHA-256 memory zeroing & Publish-mode safety in `WithApiKeyAuth`/`WithApiKeyHash`, `UseServiceAddressFromConfiguration` URI validation & secret-safe error messages, workflow SHA pinning & OIDC/SLSA/`--latest=false`, and test determinism.
- **`dotnet-clean-reviewer`:** Verify SOLID/SRP cohesion across `ServiceBrokerResourceBuilderExtensions`, `ServiceBrokerDatabaseScriptBuilder`, `ServiceBrokerApiKeyHasher`, and `ServiceBrokerApiKeyConfigurationState`; clean separation between `ServiceBroker.Net.Aspire.Hosting.Tests` and `ServiceBroker.Net.Tests`; zero duplication of `WithImageTag`/`WithImageRegistry`; clarity and maintainability of docs and release scripts.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers return **`PASS`** (`0` Blocker, `0` Major).

## Step 4 — Status Closure
1. Update `docs/fullfeature/21/README.md` status from `Planned` to `Implemented`.
2. Tag `docs/fullfeature/21-aspire-hosting-integration.md` with `[DONE]` and add the `Status` row.
3. Update `docs/fullfeature/README.md` row `#21` from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill files (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) and zero temp folders (`artifacts/pack-check`).
5. Do **not** run `git commit` automatically; present a concise suggested commit message and remind the user to configure the Trusted Publishing policy for `ServiceBroker.Net.Aspire.Hosting` (`publish-aspire-nuget.yml`) on NuGet.org before pushing the first `aspire/v*` tag.
