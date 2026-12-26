# Security Policy

## Supported Versions

Security fixes are released for the latest minor version in each active release line.

| Artifact | Supported Versions | Unsupported |
| :--- | :--- | :--- |
| NuGet packages (`ServiceBroker.Net.*`) | `6.x` | `< 6.0` |
| Container image (`ghcr.io/monarch73/servicebroker.net`) | `service/v6.x` | `< service/v6.0` |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues, discussions, or pull requests.**

Report vulnerabilities privately via **GitHub Private Vulnerability Reporting** (Security Advisories):

1. Open the repository **Security** tab at `https://github.com/Monarch73/ServiceBroker.NET/security/advisories/new`.
2. Include:
   - Affected package(s), container tag, and `.NET` / SQL Server versions.
   - Steps to reproduce or a minimal proof of concept.
   - Potential impact and any suggested mitigation.
3. Expected response timeline:
   - **Acknowledgement:** within **72 hours**.
   - **Initial triage & severity assessment:** within **7 days**.
   - **Coordinated fix & advisory:** patched via a new `6.x` release before public disclosure.

## Default Security Posture

ServiceBroker.NET is designed with defense in depth for enterprise SQL Server environments:

- **Dual-port Kestrel isolation:** Separate HTTP control plane (`:5000` — WebUI, Management REST/OpenAPI, `/health/live`, `/health/ready`) and HTTP/2 gRPC data plane (`:5001`) so operators can isolate `:5000` from application namespaces via `NetworkPolicy` or ingress rules.
- **gRPC data-plane authentication & ACLs:** Supports `ApiKey`, `JwtBearer`, and `MutualTls` authentication paired with deny-by-default, linear-time glob endpoint ACLs (zero SQL credentials on client applications).
- **Management API & WebUI authentication & RBAC:** Supports `ApiKey`, `JwtBearer`, `OpenIdConnect`, and `ForwardedHeaders` with `Viewer` / `Operator` / `Admin` roles (plus optional `PayloadReader` overlay) and optional `ReadOnlyMode`.
- **Metadata-only payload redaction:** `EnablePayloadInspection` defaults to `false`, redacting message bodies to `[REDACTED]` in management peek and diagnostic views.
- **Strict Content Security Policy (CSP):** Embedded WebUI (`monitoring.html`) enforces strict SHA-256 script-hash CSP with zero inline event handlers.
- **Least-privilege zero-DDL SQL mode:** `ProvisioningMode=ValidateOnly` allows DBAs to provision topology via reviewed SQL scripts and run the broker under a least-privilege `sb_service_runtime` role without DDL permissions.
- **Hardened container runtime:** Official image runs as non-root `USER $APP_UID` (`1654`), supports `readOnlyRootFilesystem: true` (with a writable `/tmp` mount), and publishes multi-arch (`linux/amd64`, `linux/arm64`) manifests.
- **Non-production isolation:** `ServiceBroker.Net.TestBench` is strictly for local development, demos, and benchmarking — never deploy it to production environments, and never reference it from client or service libraries.

## Verifying Supply Chain & Container Signatures

Official container images pushed to GHCR by `.github/workflows/publish-service-docker.yml` include multi-arch BuildKit SPDX SBOMs, SLSA build provenance attestations, and keyless Cosign signatures bound to GitHub Actions OIDC identity.

```bash
IMAGE="ghcr.io/monarch73/servicebroker.net"
VERSION="6.0.4" # Replace with target release tag

# 1. Resolve the immutable image digest
DIGEST="$(docker buildx imagetools inspect "${IMAGE}:${VERSION}" --format '{{json .Manifest.Digest}}' | tr -d '"')"

# 2. Verify keyless Cosign signature
cosign verify "${IMAGE}@${DIGEST}" \
  --certificate-identity-regexp "^https://github\.com/Monarch73/ServiceBroker\.NET/\.github/workflows/publish-service-docker\.yml@" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com"

# 3. Verify GitHub SLSA build provenance attestation
gh attestation verify "oci://${IMAGE}@${DIGEST}" --repo Monarch73/ServiceBroker.NET

# 4. Inspect multi-arch index and attached SPDX SBOM / provenance manifests
docker buildx imagetools inspect "${IMAGE}@${DIGEST}"
```

Official NuGet packages (`ServiceBroker.Net.*`) are published exclusively from GitHub Actions via NuGet.org Trusted Publishing (OIDC) with SLSA build provenance attestations attached to each GitHub Release.

```bash
# Verify a downloaded NuGet package attestation
gh attestation verify ./ServiceBroker.Net.Client.6.0.4.nupkg --repo Monarch73/ServiceBroker.NET
```
