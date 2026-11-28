# NuGet Publishing & Release Pipeline Specification

**Document ID:** `SPEC-REL-NUGET`  
**Status:** Accepted & Implemented  
**Target Packages:** `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`  
**Target Registry:** [NuGet.org](https://www.nuget.org/) (`https://api.nuget.org/v3/index.json`)  
**Repository:** `https://github.com/Monarch73/ServiceBroker.NET`  
**CI/CD Platform:** GitHub Actions ([`.github/workflows/publish-nuget.yml`](../.github/workflows/publish-nuget.yml))  
**Related Specs & ADRs:** [`ADR-011`](spec/adr/ADR-011.md) (Client–Server Boundary), [`NFR-012`](spec/02-non-functional-requirements.md) (`.NET 11` Hygiene), [`NFR-022`](spec/02-non-functional-requirements.md) (TestBench Isolation)

---

## 1. Purpose & Scope

This specification defines the automated GitHub Actions release pipeline for packaging, verifying, and publishing the **ServiceBroker.NET** client SDK packages to **NuGet.org**, including versioning strategy, package dependency layout, authentication/security controls, pre-publish verification gates, and GitHub Release creation.

### In Scope
- Packing and publishing `ServiceBroker.Net.Abstractions` (`.nupkg` + `.snupkg`) and `ServiceBroker.Net.Client` (`.nupkg` + `.snupkg`) to NuGet.org.
- Tag-driven SemVer 2.0 versioning (`client/vX.Y.Z` and prerelease `client/vX.Y.Z-<label>`).
- Automated quality, boundary (`ADR-011`), and consumer smoke-test gates before pushing to NuGet.org.
- NuGet.org Trusted Publishing (OIDC) with optional API key fallback.
- GitHub Release creation with attached package artifacts and generated release notes.

### Out of Scope
- Publishing `ServiceBroker.Net.Service` or `ServiceBroker.Net.TestBench` to NuGet.org (these are container/host applications, not NuGet libraries).
- Container image publishing (`ghcr.io` / Docker Hub) for `ServiceBroker.Net.Service` (can be covered by a separate `service/vX.Y.Z` workflow).

---

## 2. Architectural Recommendations ("The Standard Way")

Before finalizing the workflow implementation, three design choices govern how standard, maintainable, and safe the release pipeline will be.

### 2.1 Package Dependency Layout: Transitive NuGet Dependency vs. Embedded DLL

> **Requirement:** Installing `ServiceBroker.Net.Client` must give developers everything they need, including `ServiceBroker.Net.Abstractions`.

| Aspect | Option A: Publish Both Packages in Lockstep *(Recommended Standard)* | Option B: Embed `Abstractions.dll` Inside `Client.nupkg` |
| :--- | :--- | :--- |
| **Developer install command** | `dotnet add package ServiceBroker.Net.Client` *(automatically pulls `ServiceBroker.Net.Abstractions`)* | `dotnet add package ServiceBroker.Net.Client` |
| **Shared contracts project support** | Supported: domain contract libraries (`MyApp.Contracts`) can reference lightweight `ServiceBroker.Net.Abstractions` without pulling gRPC/Protobuf dependencies | Broken: forces gRPC/Protobuf onto every DTO-only project |
| **Diamond dependency safety** | Safe: NuGet resolves one canonical `ServiceBroker.Net.Abstractions` assembly | Hazardous: can cause `CS0433` duplicate type conflicts if `Abstractions` is ever referenced separately |
| **Ecosystem alignment** | Standard pattern used by `Microsoft.Extensions.*`, `MassTransit`, `Grpc.Net.Client`, `Azure.*` | Non-standard workaround for private internal assemblies only |
| **Project configuration needed** | Already configured (`<ProjectReference>` + `<IsPackable>true</IsPackable>` in both `.csproj` files) | Requires custom MSBuild `TargetsForTfmSpecificBuildOutput` hacks |

**Recommendation:** Adopt **Option A**. Publish **both** `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` at the exact same SemVer version on every release, pushing `Abstractions` first (or together with `--skip-duplicate`). `dotnet pack` automatically declares:

```xml
<dependency id="ServiceBroker.Net.Abstractions" version="2.0.0" exclude="Build,Analyzers" />
```

End users still only run `dotnet add package ServiceBroker.Net.Client`.

---

### 2.2 Versioning Strategy & Tag Schema (`client/vX.Y.Z`)

Because this repository ships both the **Client SDK (NuGet)** and the **Broker Service (Docker)**, component-scoped tags (`client/vX.Y.Z`) are a well-established monorepo pattern—they allow independent client SDK releases without triggering server container builds.

> **Tag Casing Recommendation:** Prefer lowercase **`client/vX.Y.Z`** (e.g., `client/v2.0.0`, `client/v2.1.0-preview.1`) over uppercase `client/Vx.x.x`. Lowercase `v` is the universal SemVer / Git / GitHub convention and avoids case-sensitivity mismatches in GitHub Actions `on.push.tags` filters. (If desired, the workflow can still accept both `client/v*` and `client/V*`.)

#### Tooling Comparison

| Aspect | Option 1: GitVersion v6 (`GitTools/actions`) | Option 2: MinVer (MSBuild) *(Modern .NET OSS Standard)* | Option 3: Pure Tag-Driven Native (`github.ref_name`) *(Simplest Standard)* |
| :--- | :--- | :--- | :--- |
| **How it works** | External CLI + `GitVersion.yml` computes SemVer from Git history & tags | NuGet package (`MinVer`) computes SemVer inside MSBuild directly from Git tags | Workflow parses `client/vX.Y.Z` tag directly and passes `-p:Version=` to `dotnet pack` |
| **Custom tag prefix (`client/v`)** | Supported (`tag-prefix: '^client/[vV]'`) | Supported (`<MinVerTagPrefix>client/v</MinVerTagPrefix>`) | Supported natively via shell/regex |
| **Local dev = CI parity** | Requires local `dotnet-gitversion` tool | Identical everywhere (`dotnet build`/`dotnet pack` just works) | Uses `<VersionPrefix>` locally; exact tag version in CI |
| **Prerelease tags** | Full branch + tag prerelease calculation (`2.0.1-alpha.3`) | Automatic height on untagged commits (`2.0.1-alpha.0.3`) + exact on tag (`2.0.0-rc.1`) | Exact on prerelease tags (`client/v2.0.0-rc.1` → `2.0.0-rc.1`) |
| **Maintenance & complexity** | Highest (`fetch-depth: 0`, GitVersion v5→v6 schema changes, branch rules) | Very low (1 package reference + 1 MSBuild property, `fetch-depth: 0`) | Lowest (zero external dependencies, shallow clone works) |

**Recommendation:**
- Choose **Option 3 (Pure Tag-Driven Native)** or **Option 2 (`MinVer`)** if you want the cleanest, lowest-maintenance standard for tag-driven NuGet releases.
- Choose **Option 1 (GitVersion v6)** if you specifically want automatic branch-based SemVer calculation across `main`, `release/*`, and feature branches for continuous pre-release feeds.
- **This spec defines a modular `resolve-version` step** and provides complete, ready-to-use configuration for **both** the GitVersion v6 approach (your initial vision) and the recommended lightweight alternatives (`MinVer` / Pure Tag-Driven).

---

### 2.3 NuGet.org Authentication: Trusted Publishing (OIDC) vs. API Key

| Aspect | Trusted Publishing (OIDC via `NuGet/login@v1`) *(Recommended Standard)* | Classic `NUGET_API_KEY` Repository Secret |
| :--- | :--- | :--- |
| **Credential lifetime** | Short-lived OIDC token (~1 hour), minted per workflow run | Long-lived static secret (max 365 days; requires manual rotation) |
| **Secret leakage risk** | Near-zero (no secret stored in GitHub) | Medium (must guard and rotate manually) |
| **NuGet.org setup** | Configure 1 Trusted Publishing Policy on nuget.org (owner, repo, workflow filename, environment) | Generate scoped API key on nuget.org and save as GitHub Environment secret |

**Recommendation:** Use **NuGet.org Trusted Publishing (OIDC)** bound to a protected GitHub Environment (`nuget-production`). Document the `NUGET_API_KEY` fallback only for interim testing before Trusted Publishing is configured.

---

## 3. Pipeline Architecture & Workflow Stages

```mermaid
flowchart LR
    T["Git Tag Push<br/>client/vX.Y.Z<br/>(or manual dry-run)"] --> V["1. Resolve & Validate<br/>SemVer Version"]
    V --> B["2. Build & Unit Tests<br/>(.NET 11 Release)"]
    B --> P["3. Pack .nupkg & .snupkg<br/>(Abstractions + Client)"]
    P --> G["4. Package Verification Gate<br/>(Nuspec, ADR-011, Smoke Install)"]
    G --> A["5. Upload Artifacts<br/>(Always)"]
    A --> |Tag Push & Not Dry-Run| E["6. Environment Gate<br/>(nuget-production)"]
    E --> N["7. OIDC Login & Push<br/>to NuGet.org"]
    N --> R["8. Create GitHub Release<br/>(Tag + Notes + Packages)"]
```

---

## 4. Normative Requirements

| ID | Priority | Requirement | Verification |
| :--- | :--- | :--- | :--- |
| `REL-01` | Must | Workflow triggers automatically on Git tag pushes matching `client/v*` (optionally `client/V*`) and supports manual `workflow_dispatch` with a `dry_run` boolean (default `true`). | Workflow YAML triggers & dry-run execution. |
| `REL-02` | Must | Resolved version MUST be a valid SemVer 2.0 string (`MAJOR.MINOR.PATCH[-prerelease]`), with zero leading `v` or `client/` prefix in the `.nupkg` version. | Strict regex validation before build. |
| `REL-03` | Must | Both `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` MUST be packed with the exact same `Version`, `IncludeSymbols=true`, `SymbolPackageFormat=snupkg`, `ContinuousIntegrationBuild=true`, and `Deterministic=true`. | Artifact inspection in verification job. |
| `REL-04` | Must | `ServiceBroker.Net.Client.nuspec` MUST declare a dependency on `ServiceBroker.Net.Abstractions` matching the exact release version and MUST have **zero** dependency on `Microsoft.Data.SqlClient` (`ADR-011`) or `ServiceBroker.Net.TestBench` (`NFR-022`). | Automated XML/nuspec assertion script prior to push. |
| `REL-05` | Must | All unit tests (`dotnet test --filter TestCategory=Unit`) MUST pass in `Release` configuration (`0` warnings, `0` errors) before packing/publishing. | CI job fails fast before push stage. |
| `REL-06` | Must | Before pushing to NuGet.org, a clean throwaway `.NET 11` consumer project MUST restore `ServiceBroker.Net.Client` from the local packed directory (with `--source ./artifacts/nupkg`), resolve `ServiceBroker.Net.Abstractions` transitively, and compile against `IBus` / `AddServiceBrokerClient`. | Automated consumer smoke-test step. |
| `REL-07` | Must | Publishing MUST occur in a separate job scoped to the `nuget-production` GitHub Environment with minimal permissions (`id-token: write`, `contents: write` only in publish/release job; `contents: read` in build/verify job). | Workflow `permissions` & `environment` review. |
| `REL-08` | Must | Push order MUST publish `ServiceBroker.Net.Abstractions` before `ServiceBroker.Net.Client` (both `.nupkg` and `.snupkg`) using `--skip-duplicate` for safe idempotent retries. | Push step logs & NuGet.org verification. |
| `REL-09` | Must | `Directory.Build.props` MUST include complete NuGet metadata (`RepositoryUrl`, `PackageProjectUrl`, `PackageLicenseExpression`, `PackageReadmeFile`, `PublishRepositoryUrl`, `EmbedUntrackedSources`) and enable `<EnablePackageValidation>true</EnablePackageValidation>` on packable libraries. | `dotnet pack` warnings = 0 & NuGet Package Explorer check. |
| `REL-10` | Must | A GitHub Release MUST be created for the pushed tag (`client/vX.Y.Z`) with auto-generated release notes, `.nupkg`/`.snupkg` attachments, and automatic `prerelease: true` flagging when the SemVer contains `-`. | GitHub Releases UI check. |
| `REL-11` | Should | Concurrency group prevents overlapping publishes for the same tag ref (`cancel-in-progress: false` on release tags so an in-flight NuGet push is never half-aborted). | Workflow `concurrency` block. |
| `REL-12` | Should | Generate SLSA build provenance attestations (`actions/attest-build-provenance`) for `.nupkg` artifacts when publishing from a public GitHub repository. | GitHub Attestations tab. |

---

## 5. Repository Metadata & Build Configuration (Applied)

[`Directory.Build.props`](../Directory.Build.props) configures shared NuGet metadata (`Authors`, `Company`, `Product`, `PackageLicenseExpression` = `MIT`, `PackageTags`, `RepositoryType` = `git`, `RepositoryUrl`, `PackageProjectUrl`, `PackageReleaseNotes`, `PublishRepositoryUrl`, `EmbedUntrackedSources`, `IncludeSymbols`, `SymbolPackageFormat` = `snupkg`, and MinVer properties):

```xml
<PropertyGroup>
  <RepositoryUrl>https://github.com/Monarch73/ServiceBroker.NET</RepositoryUrl>
  <PackageProjectUrl>https://github.com/Monarch73/ServiceBroker.NET</PackageProjectUrl>
  <PackageReleaseNotes>https://github.com/Monarch73/ServiceBroker.NET/releases</PackageReleaseNotes>
  <MinVerTagPrefix>client/v</MinVerTagPrefix>
  <MinVerDefaultPreReleaseIdentifiers>alpha.0</MinVerDefaultPreReleaseIdentifiers>
</PropertyGroup>
```

Both packable projects enable `<EnablePackageValidation>true</EnablePackageValidation>` and reference `MinVer` (`8.0.0`, `PrivateAssets="All"`):
- [`src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`](../src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj)
- [`src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`](../src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj)

Both Dockerfiles ([`src/ServiceBroker.Net.Service/Dockerfile`](../src/ServiceBroker.Net.Service/Dockerfile) and [`src/ServiceBroker.Net.TestBench/Dockerfile`](../src/ServiceBroker.Net.TestBench/Dockerfile)) pass `-p:MinVerSkip=true` during `dotnet publish` so container builds without `.git` history do not emit `MINVER1001` under `TreatWarningsAsErrors=true`.

*(Optional enhancement: add a `128x128` PNG package icon via `<PackageIcon>icon.png</PackageIcon>` so the packages display a branded icon on NuGet.org.)*

---

## 6. Version Resolution Configurations

### Option 1: GitVersion v6 (`GitVersion.yml`) — Matches `client/vX.Y.Z` Vision

Place `GitVersion.yml` at the repository root:

```yaml
workflow: GitHubFlow/v1
tag-prefix: '^client/[vV]'
assembly-versioning-scheme: MajorMinorPatch
assembly-file-versioning-scheme: MajorMinorPatch
assembly-informational-format: '{InformationalVersion}'
commit-message-incrementing: Enabled
major-version-bump-message: '\+semver:\s?(breaking|major)'
minor-version-bump-message: '\+semver:\s?(feature|minor)'
patch-version-bump-message: '\+semver:\s?(fix|patch)'
no-bump-message: '\+semver:\s?(none|skip)'
```

> **Note on `GitVersion` with `client/v` tags:**
> - Requires `actions/checkout@v4` with `fetch-depth: 0` so GitVersion can walk full tag history.
> - Pushing tag `client/v2.0.0` produces `SemVer = 2.0.0`, `FullSemVer = 2.0.0`, `AssemblySemVer = 2.0.0.0`.
> - Pushing tag `client/v2.1.0-rc.1` produces `SemVer = 2.1.0-rc.1` (marked as prerelease on NuGet.org & GitHub Releases).
> - Because `tag-prefix` filters specifically to `^client/[vV]`, future server tags like `service/v2.0.0` are ignored by the client version calculation.

In GitHub Actions:
```yaml
- name: Install GitVersion
  uses: gittools/actions/gitversion/setup@v3
  with:
    versionSpec: '6.x'

- name: Determine Version (GitVersion)
  id: gitversion
  uses: gittools/actions/gitversion/execute@v3
  with:
    useConfigFile: true
    configFilePath: GitVersion.yml
```

---

### Option 2 (Alternative): MinVer (Zero External CI Actions)

Add to `Directory.Packages.props` and both packable `.csproj` files (or `Directory.Build.props` for packable projects):
```xml
<PackageReference Include="MinVer" PrivateAssets="All" />
```
```xml
<PropertyGroup>
  <MinVerTagPrefix>client/v</MinVerTagPrefix>
  <MinVerDefaultPreReleaseIdentifiers>alpha.0</MinVerDefaultPreReleaseIdentifiers>
</PropertyGroup>
```
With `fetch-depth: 0`, `dotnet pack -c Release -p:ContinuousIntegrationBuild=true` automatically versions both packages from `client/vX.Y.Z` tags—locally and in CI—with zero `GitVersion.yml` or extra workflow actions.

---

### Option 3 (Alternative): Pure Tag-Driven Native (Zero Extra Packages)

No extra tools or packages. Extract and validate the SemVer directly from `github.ref_name` (or manual `workflow_dispatch` input):

```bash
TAG="${GITHUB_REF_NAME}"
VERSION="${TAG#client/}"
VERSION="${VERSION#[vV]}"
if [[ ! "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "::error::Invalid SemVer version '$VERSION' derived from tag '$TAG'."
  exit 1
fi
```

Then pass `-p:Version=$VERSION -p:PackageVersion=$VERSION` to `dotnet pack`.

---

## 7. Implemented GitHub Actions Workflow ([`.github/workflows/publish-nuget.yml`](../.github/workflows/publish-nuget.yml))

The implemented workflow splits the release pipeline into two isolated jobs:
1. **`build-and-verify`** (`permissions: contents: read`):
   - Checks out full Git history (`fetch-depth: 0`) so MinVer & SourceLink resolve tags cleanly.
   - Resolves the SemVer version via `dotnet msbuild ... -t:MinVer -getProperty:PackageVersion`, validates SemVer 2.0 format, and asserts exact tag parity on `client/v*` / `client/V*` pushes.
   - Builds `Release` (`-p:ContinuousIntegrationBuild=true`), runs `TestCategory=Unit`, and packs `ServiceBroker.Net.Abstractions` + `ServiceBroker.Net.Client` (`.nupkg` + `.snupkg`).
   - Runs automated `.nuspec` verification (exact `Abstractions` dependency, zero `Microsoft.Data.SqlClient`, zero `TestBench`, zero `MinVer` leakage) and compiles a clean `.NET 11` throwaway consumer app installed from the local packed directory.
   - Uploads verified `.nupkg` & `.snupkg` artifacts.
2. **`publish-nuget`** (`environment: nuget-production`, `permissions: id-token: write, contents: write, attestations: write`):
   - Runs **only** on real `client/v*` / `client/V*` tag pushes (skipped on `workflow_dispatch` dry runs).
   - Validates `vars.NUGET_USERNAME` is configured in the `nuget-production` environment and exchanges the GitHub OIDC token for a short-lived NuGet API key via `NuGet/login@v1` (Trusted Publishing — zero stored secrets).
   - Pushes `ServiceBroker.Net.Abstractions` first, then `ServiceBroker.Net.Client` (`--skip-duplicate`), generates SLSA build provenance attestations (`actions/attest-build-provenance@v2`), and creates the GitHub Release with attached packages and auto-generated notes.

See the authoritative workflow definition in [`.github/workflows/publish-nuget.yml`](../.github/workflows/publish-nuget.yml).

> **Symbol Push Behavior:** `dotnet nuget push` automatically detects and uploads the adjacent `.snupkg` file alongside each `.nupkg` when targeting `https://api.nuget.org/v3/index.json`—no separate `.snupkg` push command is required.

---

## 8. One-Time Setup Checklist (GitHub & NuGet.org)

1. **GitHub Environment (`nuget-production`):**
   - Go to **Repository Settings → Environments → New environment → `nuget-production`**.
   - Under **Deployment branches and tags**, restrict to tags matching `client/v*` and `client/V*`.
   - *(Optional)* Enable **Required reviewers** for manual approval before NuGet.org push.
   - Under **Environment variables** (not secrets), add **`NUGET_USERNAME`** = your NuGet.org profile username *(profile name, not email address)*.
2. **NuGet.org Trusted Publishing Policy:**
   - Sign in to [nuget.org](https://www.nuget.org/) → **Account → Trusted Publishing → Create**.
   - Policy Name: `ServiceBroker.NET GitHub Actions`
   - Repository Owner: `Monarch73`
   - Repository: `ServiceBroker.NET`
   - Workflow File: `publish-nuget.yml`
   - Environment: `nuget-production`
3. **Reserve Package ID Prefix on NuGet.org (Recommended):**
   - Reserve `ServiceBroker.Net.*` once the first package is published so third parties cannot typosquat adjacent package IDs.

---

## 9. Release Procedure (Day-to-Day Developer Flow)

1. Ensure `main` is green (`dotnet build -c Release` and tests pass).
2. *(Optional)* Trigger **Actions → Publish Client NuGet Packages → Run workflow** with `dry_run: true` and `version_override: 2.0.0-rc.1` to test the full pack + verification + smoke-install pipeline without publishing.
3. Tag and push a release (`client/vX.Y.Z` or `client/VX.Y.Z`):
   ```bash
   git checkout main
   git pull --ff-only
   git tag -a client/v2.0.0 -m "Release ServiceBroker.NET Client SDK v2.0.0"
   git push origin client/v2.0.0
   ```
   - For a prerelease (e.g., RC or preview):
     ```bash
     git tag -a client/v2.0.0-rc.1 -m "Release Candidate 1"
     git push origin client/v2.0.0-rc.1
     ```
4. Monitor the GitHub Actions run (`build-and-verify` → `publish-nuget`).
5. Confirm both packages appear on NuGet.org and the GitHub Release is published.

---

## 10. Finalized Decisions

| # | Decision | Final Choice | Implementation |
| :--- | :--- | :--- | :--- |
| **D1** | **Versioning Engine** | **MinVer `8.0.0`** | Added centrally in [`Directory.Packages.props`](../Directory.Packages.props) and referenced (`PrivateAssets="All"`) in `Abstractions` & `Client`; Dockerfiles pass `-p:MinVerSkip=true` to avoid `MINVER1001` when `.git` is absent. |
| **D2** | **Tag Prefix & Casing** | **`client/vX.Y.Z` (accepts `v` / `V`)** | `<MinVerTagPrefix>client/v</MinVerTagPrefix>` (case-insensitive in MinVer) + workflow tag triggers `client/v*` & `client/V*`. |
| **D3** | **NuGet.org Auth** | **Trusted Publishing (OIDC via `NuGet/login@v1`)** | Passwordless short-lived token minted via `id-token: write` in protected GitHub Environment `nuget-production` using `vars.NUGET_USERNAME` ([`.github/workflows/publish-nuget.yml`](../.github/workflows/publish-nuget.yml)). |
| **D4** | **Repository Metadata URL** | **`https://github.com/Monarch73/ServiceBroker.NET`** | Configured for `RepositoryUrl`, `PackageProjectUrl`, and `PackageReleaseNotes` in [`Directory.Build.props`](../Directory.Build.props). |
| **D5** | **Package Dependency Layout** | **Lockstep transitive NuGet dependency** | Both `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` are packed & pushed in lockstep (`Abstractions` first, `--skip-duplicate`); consumers install `ServiceBroker.Net.Client` only. |
