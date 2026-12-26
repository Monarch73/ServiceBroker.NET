# Wave 1 — CI Workflow, Release `Latest` Hygiene, `SECURITY.md` & Multi-Arch Container Hardening

## Goal
Establish public CI verification signals, ensure `service/v*` remains GitHub's `Latest` release, harden `ServiceBroker.Net.Service` container publishing (`linux/amd64,linux/arm64` + SBOM + Cosign keyless signing), add root `SECURITY.md`, and document external GitHub metadata actions cleanly.

## Files to Create / Modify
1. **Create `.github/workflows/ci.yml`:**
   - Triggers: `push` (`branches: [main]`), `pull_request` (`branches: [main]`), `workflow_dispatch`.
   - Concurrency: `group: ci-${{ github.ref }}`, `cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}`.
   - Permissions: `contents: read`.
   - All actions pinned to 40-char commit SHAs (matching existing workflows: `actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1`, `actions/setup-dotnet@0f4a354dd5547a28c70b7853dbd95d5b67886e73 # v6.1.0`).
   - Job `build-and-unit-tests` (`ubuntu-latest`):
     - `dotnet restore ServiceBroker.Net.slnx`
     - `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`
     - `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore -p:ContinuousIntegrationBuild=true`
     - `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --blame-hang-timeout 60s --filter TestCategory=Unit --verbosity normal`
   - Job `sql-integration-tests` (`ubuntu-latest`, `needs: build-and-unit-tests`):
     - Checkout, `setup-dotnet` (`global.json`), `dotnet test src/ServiceBroker.Net.Tests --configuration Release --blame-hang-timeout 180s --filter TestCategory=Integration --verbosity normal` (uses pre-installed Docker for `Testcontainers.MsSql`).
2. **Modify all 5 NuGet publish workflows** to pass `--latest=false` on `gh release create` **only when `IS_PRERELEASE != "true"`** (prerelease releases are never marked `Latest`, and combining `--prerelease` with `--latest=false` can fail in `gh`):
   - `.github/workflows/publish-nuget.yml`
   - `.github/workflows/publish-testing-nuget.yml`
   - `.github/workflows/publish-sagas-nuget.yml`
   - `.github/workflows/publish-outbox-nuget.yml`
   - `.github/workflows/publish-efcore-nuget.yml`
   In each file's `Create or Update GitHub Release` step, add:
   ```bash
   if [[ "$IS_PRERELEASE" == "true" ]]; then
     FLAGS+=(--prerelease)
   else
     FLAGS+=(--latest=false)
   fi
   ```
   so NuGet package releases never override GitHub's `Latest` broker release.
3. **Modify `src/ServiceBroker.Net.Service/Dockerfile`:**
   - Change line 3 to `FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build` so multi-arch builds execute Roslyn/MSBuild/Grpc.Tools natively without QEMU SDK emulation.
   - Keep `FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final`, `EXPOSE 5000`, `EXPOSE 5001`, `USER $APP_UID`, and `ENTRYPOINT ["dotnet", "ServiceBroker.Net.Service.dll"]`.
4. **Modify `.github/workflows/publish-service-docker.yml`:**
   - Add SHA-pinned `docker/setup-qemu-action` before `docker/setup-buildx-action` in both `build-and-verify` and `publish-ghcr`.
   - Set `platforms: linux/amd64,linux/arm64` in both `Build Docker Image (Verify)` and `Build & Push Image to GHCR`.
   - On `Build & Push Image to GHCR`: add `sbom: true` and `provenance: mode=max` (attaches SPDX SBOM & SLSA provenance to GHCR multi-arch OCI index).
   - Keep `actions/attest-build-provenance`.
   - Add SHA-pinned `sigstore/cosign-installer` and keyless signing step (`cosign sign --yes "${IMAGE_NAME}@${DIGEST}"` with `COSIGN_YES=true`, using existing `id-token: write` permission).
   - Verify **every** newly added action commit SHA (`docker/setup-qemu-action`, `sigstore/cosign-installer`) live via `git ls-remote --tags` and record exact `# vX.Y.Z` tag comments.
   - In `Create or Update GitHub Release`: pass `--latest` **only when `IS_PRERELEASE != "true"`** (`if [[ "$IS_PRERELEASE" == "true" ]]; then FLAGS+=(--prerelease); else FLAGS+=(--latest); fi`), and add multi-arch (`linux/amd64`, `linux/arm64`), SBOM, and `cosign verify` verification instructions to release notes.
5. **Create `SECURITY.md` (repo root):**
   - Supported versions table (`6.x` NuGet packages & `service/v6.x` GHCR image supported; `< 6.0` unsupported).
   - Reporting a vulnerability via GitHub Private Vulnerability Reporting / Security Advisories (never public issues), expected acknowledgement (`72h`) and triage timeline.
   - Default security posture summary: `:5000`/`:5001` dual-port Kestrel isolation, gRPC auth (`ApiKey`/`JwtBearer`/`MutualTls`) + deny-by-default linear-time glob ACLs, Management auth (`ApiKey`/`JwtBearer`/`OpenIdConnect`/`ForwardedHeaders`) + RBAC, metadata-only payload redaction (`EnablePayloadInspection=false`), strict SHA-256 script-hash CSP, least-privilege zero-DDL `sb_service_runtime` SQL role (`ValidateOnly`), non-root container (`UID 1654`), and `ServiceBroker.Net.TestBench` non-production boundary.
   - Supply-chain verification commands (`cosign verify`, `gh attestation verify`, `docker buildx imagetools inspect` for SPDX SBOM).
6. **Create `docs/github-metadata-checklist.md`:**
   - Exact ready-to-run `gh` CLI commands for:
     - Neutral About description & 12 purely technical Topics (`dotnet`, `csharp`, `sql-server`, `service-broker`, `grpc`, `message-broker`, `microservices`, `outbox-pattern`, `opentelemetry`, `event-driven`, `devops`, `mit-license`).
     - Switching live `Latest` release: `gh release edit service/v6.0.4 --repo Monarch73/ServiceBroker.NET --latest`.
     - Enabling GitHub Discussions: `gh repo edit Monarch73/ServiceBroker.NET --enable-discussions`.
   - Web UI checklist: uploading `docs/assets/social-preview.png` (`1280x640`), enabling Private Vulnerability Reporting, confirming GHCR package public visibility, verifying first `CI` workflow green badge.
7. **(If Q2 approved)** Update `<PackageTags>` in `Directory.Build.props` to `sql-server;service-broker;messaging;grpc;pubsub;dlq;outbox;sagas;opentelemetry;microservices;dotnet`.

## Verification Gate
1. Confirm `dotnet --version` starts with `10.`.
2. Validate YAML syntax of all 7 `.github/workflows/*.yml` files (zero tabs, balanced expressions, all third-party actions pinned to 40-char commit SHAs verified live via `git ls-remote --tags`, zero CRLF/BOM).
3. Run `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`, `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore`, and `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
4. Verify `docker build -f src/ServiceBroker.Net.Service/Dockerfile .` succeeds locally (if Docker daemon is running).
