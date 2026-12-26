# GitHub Repository Metadata & Release Checklist

This checklist separates **external GitHub repository settings** (executed manually via `gh` CLI or the GitHub Web UI) from committed repository deliverables.

All description text and topics below are **strictly technical and trademark-free**.

---

## 1. Automated `gh` CLI Commands

Run after merging Feature #19 into `main` (requires `gh auth login` with repository admin permissions):

### Set Neutral About Description & Technical Topics

```bash
gh repo edit Monarch73/ServiceBroker.NET \
  --description "MIT-licensed .NET 10 client-server message broker on native SQL Server Service Broker: HTTP/2 gRPC, zero SQL credentials on clients, outbox/inbox, sagas, scheduling, selective DLQ, OpenTelemetry, and RBAC WebUI." \
  --add-topic dotnet \
  --add-topic csharp \
  --add-topic sql-server \
  --add-topic service-broker \
  --add-topic grpc \
  --add-topic message-broker \
  --add-topic microservices \
  --add-topic outbox-pattern \
  --add-topic opentelemetry \
  --add-topic event-driven \
  --add-topic devops \
  --add-topic mit-license
```

### Ensure Broker Service Is Marked as GitHub `Latest` Release

Future NuGet releases pass `--latest=false` automatically; run this once to align the currently published `v6.0.4` release line:

```bash
gh release edit service/v6.0.4 \
  --repo Monarch73/ServiceBroker.NET \
  --latest
```

### Enable GitHub Discussions

```bash
gh repo edit Monarch73/ServiceBroker.NET --enable-discussions
```

---

## 2. GitHub Web UI Steps

1. **Upload Social Preview Image (`1280×640`):**
   - Go to **Settings → General → Social preview → Edit → Upload an image...**
   - Upload `docs/assets/social-preview.png` (generated in Wave 4).
2. **Enable Private Vulnerability Reporting:**
   - Go to **Settings → Advanced Security → Private vulnerability reporting** and click **Enable** so links in [`SECURITY.md`](../SECURITY.md) accept private advisories.
3. **Confirm GHCR Package Visibility:**
   - Go to **Packages → `servicebroker.net` → Package settings** and verify visibility is **Public** so `docker pull ghcr.io/monarch73/servicebroker.net:latest` works without authentication.
4. **Verify First `CI` Workflow Run:**
   - Confirm `.github/workflows/ci.yml` succeeds on `main` (both `build-and-unit-tests` and `sql-integration-tests`) so the CI status badge in `README.md` renders green.
5. **Confirm `nuget-production` Environment Tag Rules (for future releases):**
   - Under **Settings → Environments → `nuget-production` → Deployment branches and tags**, verify all 5 NuGet tag patterns remain enabled: `client/v*`, `testing/v*`, `sagas/v*`, `outbox/v*`, `efcore/v*`.
