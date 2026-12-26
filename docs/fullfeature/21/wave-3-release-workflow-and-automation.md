# Wave 3 — Release Workflow (`aspire/v*`) & Release Script Automation

## Goal
Bring `ServiceBroker.Net.Aspire.Hosting` to 100% release-automation parity with the existing 6 NuGet packages: add `.github/workflows/publish-aspire-nuget.yml` (Trusted Publishing OIDC, SLSA attestation, `--latest=false`, strict `.nuspec` boundary checks, zero smoke-test bloat), register `aspire/v<Version>` in `scripts/New-ReleaseTags.ps1`, and synchronize `ServiceBrokerContainerImageTags.DefaultTag` automatically in `scripts/Update-ReleaseReferences.ps1`.

## Files to Create / Modify

1. **Create `.github/workflows/publish-aspire-nuget.yml`:**
   - Name: `Publish Aspire Hosting NuGet Package`
   - Triggers:
     - `push: tags: ['aspire/v*']`
     - `workflow_dispatch:` inputs:
       - `dry_run` (`boolean`, default `true`, description: `'Build, pack, and verify without pushing to NuGet.org'`)
       - `version_override` (`string`, default `''`, description: `'Optional SemVer override for ServiceBroker.Net.Aspire.Hosting (e.g. 6.1.0-preview.1)'`)
   - Concurrency: `group: publish-aspire-nuget-${{ github.ref }}`, `cancel-in-progress: false`.
   - Top-level permissions: `contents: read`.
   - Action SHA pins (matching `publish-sagas-nuget.yml` and `publish-outbox-nuget.yml`):
     - `actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1`
     - `actions/setup-dotnet@0f4a354dd5547a28c70b7853dbd95d5b67886e73 # v6.1.0`
     - `actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9 # v7.0.2`
     - `actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333 # v8.0.2`
     - `NuGet/login@8d196754b4036150537f80ac539e15c2f1028841 # v1.2.0`
     - `actions/attest-build-provenance@4d101475d8b20a2381f78447822ac1eab6504dd8 # v4.2.2`
   - **Job 1: `build-and-verify` (`ubuntu-latest`, outputs `version`, `is_prerelease`):**
     1. Checkout (`fetch-depth: 0`)
     2. Setup `.NET 10` (`global-json-file: global.json`)
     3. `dotnet restore ServiceBroker.Net.slnx`
     4. `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`
     5. Resolve & validate version via MinVer:
        - Passes `-p:AspireMinVerVersionOverride=$OVERRIDE` when `inputs.version_override` is non-empty.
        - Queries `dotnet msbuild src/ServiceBroker.Net.Aspire.Hosting/ServiceBroker.Net.Aspire.Hosting.csproj -t:MinVer -getProperty:PackageVersion -p:Configuration=Release "${MINVER_ARGS[@]}"`.
        - Validates SemVer 2.0 regex `^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`.
        - On `refs/tags/aspire/*` pushes without override, asserts `GITHUB_REF_NAME == aspire/v*` and `$VER == ${GITHUB_REF_NAME#aspire/v}`.
        - Emits `semver` and `is_prerelease`.
     6. Build Release:
        - `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore -p:ContinuousIntegrationBuild=true "${MINVER_ARGS[@]}"`
     7. Run Unit Tests (lean, fast — zero smoke-test bloat):
        - `dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`
        - `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter "FullyQualifiedName~ArchitectureGuardTests" --verbosity normal`
     8. Pack `ServiceBroker.Net.Aspire.Hosting`:
        - `dotnet pack src/ServiceBroker.Net.Aspire.Hosting/ServiceBroker.Net.Aspire.Hosting.csproj --configuration Release --no-build -o artifacts/nupkg -p:ContinuousIntegrationBuild=true "${MINVER_ARGS[@]}"`
     9. Verify Package Contents, Nuspec Dependencies & Boundary (`shell: pwsh`):
        - Assert `ServiceBroker.Net.Aspire.Hosting.$ver.nupkg` and `.snupkg` exist.
        - Assert `README.md` and `lib/net10.0/ServiceBroker.Net.Aspire.Hosting.xml` are present inside `.nupkg`.
        - Parse `.nuspec` XML and verify:
          - **Required dependencies present:** `Aspire.Hosting` and `Aspire.Hosting.SqlServer`.
          - **Forbidden dependencies absent:**
            - `^Aspire\.Hosting\.AppHost$`
            - `^Aspire\.Hosting\.Testing$`
            - `^ServiceBroker\.Net\.` *(zero dependency on any core library or service)*
            - `^Microsoft\.Data\.SqlClient$`
            - `^Microsoft\.EntityFrameworkCore`
            - `^Grpc\.`
            - `^MinVer$`
            - `^Roslynator`
     10. Upload artifacts (`nuget-aspire-hosting-package-${{ steps.version.outputs.semver }}`, `artifacts/nupkg/*.*nupkg`, retention `30` days).
   - **Job 2: `publish-nuget` (`needs: build-and-verify`):**
     - `if: startsWith(github.ref, 'refs/tags/aspire/') && (github.event_name != 'workflow_dispatch' || inputs.dry_run == false)`
     - `environment: name: nuget-production`, `url: https://www.nuget.org/packages/ServiceBroker.Net.Aspire.Hosting/${{ needs.build-and-verify.outputs.version }}`
     - `permissions: id-token: write, contents: write, attestations: write`
     - Download artifacts -> Setup `.NET 10` (`10.0.x`) -> Validate `vars.NUGET_USERNAME` -> Authenticate via `NuGet/login` (OIDC) -> `dotnet nuget push "artifacts/nupkg/ServiceBroker.Net.Aspire.Hosting.${VER}.nupkg" --source https://api.nuget.org/v3/index.json --api-key "${NUGET_API_KEY}" --skip-duplicate` -> `actions/attest-build-provenance` (`artifacts/nupkg/*.nupkg`) -> Create or update GitHub Release with `--title "Aspire Hosting v${VER}" --generate-notes` and `--prerelease` (when `IS_PRERELEASE == "true"`) or `--latest=false` (otherwise).

2. **Modify `scripts/New-ReleaseTags.ps1`:**
   - Update comment-based help (`6` -> `7` publishing workflows/tags) and list `aspire/v<Version> (.github/workflows/publish-aspire-nuget.yml)` under **Tier 2**.
   - Update Tier 2 definition:
     ```powershell
     @{
         Number = 2
         Label  = 'Tier 2 (Sagas, Outbox Abstractions & Aspire Hosting)'
         Items  = @(
             [pscustomobject]@{ Tier = 2; Tag = "sagas/v$Version";  Workflow = 'publish-sagas-nuget.yml' }
             [pscustomobject]@{ Tier = 2; Tag = "outbox/v$Version"; Workflow = 'publish-outbox-nuget.yml' }
             [pscustomobject]@{ Tier = 2; Tag = "aspire/v$Version"; Workflow = 'publish-aspire-nuget.yml' }
         )
     }
     ```
   - Update inline comments referencing "all 6 tags" to "all 7 tags".

3. **Modify `scripts/Update-ReleaseReferences.ps1`:**
   - Update comment-based help (`.DESCRIPTION`) to replace `samples/ServiceBroker.Net.Aspire/AppHost/Program.cs` with `src/ServiceBroker.Net.Aspire.Hosting/ApplicationModel/ServiceBrokerContainerImageTags.cs`.
   - Replace the obsolete `samples/ServiceBroker.Net.Aspire/AppHost/Program.cs` rule (which matched `.AddContainer("servicebroker", ...)`) with:
     ```powershell
     [pscustomobject]@{
         RelativePath = 'src/ServiceBroker.Net.Aspire.Hosting/ApplicationModel/ServiceBrokerContainerImageTags.cs'
         Rules        = @(
             [pscustomobject]@{
                 Description = 'Aspire Hosting default broker container image tag'
                 Pattern     = '(?m)^(\s*public\s+const\s+string\s+DefaultTag\s*=\s*")[^"]+(";)$'
                 Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
             }
         )
     }
     ```
   - Keep the existing rules for `Chart.yaml`, `values.yaml`, `samples/ServiceBroker.Net.Aspire/{Contracts,OrderWorker,PublisherApi,ServiceDefaults}/*.csproj`, `samples/ServiceBroker.Net.Aspire/README.md`, and `SECURITY.md`.

## Verification Gate
1. Validate `.github/workflows/publish-aspire-nuget.yml` YAML syntax (zero tabs, balanced expressions, all actions pinned to 40-char SHAs, LF line endings, no BOM).
2. Validate PowerShell syntax of `scripts/New-ReleaseTags.ps1` and `scripts/Update-ReleaseReferences.ps1` via `[System.Management.Automation.Language.Parser]::ParseFile(...)` (zero parse errors).
3. Run dry-run checks:
   - `pwsh ./scripts/New-ReleaseTags.ps1 -Version 6.99.0 -Message "Dry run" -WhatIf -SkipCleanCheck` -> confirm all 7 tags across 3 tiers preview cleanly (`aspire/v6.99.0` in Tier 2).
   - `pwsh ./scripts/Update-ReleaseReferences.ps1 -Version 6.99.0 -WhatIf -SkipHelmLint` -> confirm every file rule matches (`> 0` occurrences), including `ServiceBrokerContainerImageTags.cs`, and modifies zero files.
4. Locally run `dotnet pack src/ServiceBroker.Net.Aspire.Hosting/ServiceBroker.Net.Aspire.Hosting.csproj --configuration Release -p:AspireMinVerVersionOverride=6.0.5 -o artifacts/pack-check` and execute the exact `.nuspec` boundary checks from `publish-aspire-nuget.yml` (then delete `artifacts/pack-check`).
