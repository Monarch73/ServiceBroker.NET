# Wave 4 — Live Browser Visual Capture & Social Preview (`docs/assets/`)

## Goal
Capture authentic, crisp, dark-mode WebUI screenshots of `ServiceBroker.Net.Service` (`monitoring.html`) via headed Chrome DevTools MCP using a disposable local SQL Server instance and 100% synthetic demo data, plus render a clean `1280x640` trademark-free Social Preview image under `docs/assets/`.

## Safety & Hygiene Guardrails
- **100% Synthetic Demo Data Only:** Use strictly synthetic endpoint/message names (`orders`, `billing`, `shared-errors`, `tmp-cache-sync-*`, `urn:message:orders:submit-order:v1`). Never capture real hostnames, real SQL connection strings, real API keys, or production tokens. Keep `EnablePayloadInspection = false` so payload columns visibly display `[REDACTED]`.
- **Headed Chrome DevTools MCP Only:** Zero Playwright. Verify `0` console errors, `0` CSP violations, and `0` inline event handlers (`onclick`/`onchange`) on every captured view.
- **Asset Size Budget & Visual Inspection:** Save each PNG using `take_screenshot` with `pageId` and an absolute `filePath` under `docs/assets/`. Visually inspect every saved PNG via `read_file` to confirm crisp contrast, exact dimensions (`1280x640` for `social-preview.png`), zero clipped text, zero secrets, and file size `< 300 KB` (target `< 250 KB`) so `README.md` loads instantaneously on GitHub.

## Step-by-Step Capture Protocol

### 1. Boot Disposable Local Demo Stack
Start an ephemeral local SQL Server 2022 container (`sb_demo_webui` with `ENABLE_BROKER`) and launch a temporary local `ServiceBroker.Net.Service` configured with:
- Durable endpoints: `orders` (`DeadLetterEndpoint = "shared-errors"`), `billing`, `shared-errors`.
- Connected synthetic clients:
  - Durable consumer streams on `orders` (`orders-worker`) and `billing` (`billing-worker`).
  - Temporary fan-out client `TemporaryEndpoint("cache-sync", ...)` (`catalog-api`, `EnableDeadLetterQueue = false`).
- Synthetic queue state:
  - 3–4 dead-lettered messages in `shared-errors` (`OriginalEndpoint = "orders"`, `MessageType = "urn:message:orders:submit-order:v1"`, reasons `RetryExhausted` and `NonRetryableException`).
  - 2 pending future-scheduled messages (`ScheduledEnqueueTime` +1 hour) so KPI cards show realistic live telemetry.

### 2. Capture Dark-Mode WebUI Screenshots (`1440x900`)
Using `chrome-devtools` MCP (`new_page`, `resize_page(1440, 900)`, `navigate_page`, `take_snapshot`, `click`, `evaluate_script`, `list_console_messages`, `take_screenshot` with `pageId` + absolute `filePath`):
1. **`docs/assets/webui-overview-topology.png`:**
   - Open `http://localhost:5000/`, wait for KPIs and SVG topology to render cleanly.
   - Verify `#kpiEndpoints`, `#kpiEphemeral`, `#kpiDlq`, `#kpiScheduled`, `#kpiStreams` show realistic synthetic values, SVG shows `orders` with `DeadLetterEndpoint -> shared-errors` badge and `[Ephemeral]` violet dashed node, and `#ephemeralEndpointsCard` renders cleanly.
   - Capture screenshot to `<repo>/docs/assets/webui-overview-topology.png`.
2. **`docs/assets/webui-dlq-selective.png`:**
   - Click `Dead-Letter Queues` tab, select `shared-errors`, click `Peek DLQ`, check 2 rows so `Replay Selected (2)` and `Purge Selected (2)` buttons illuminate, and confirm `[REDACTED]` payload column and filter bar (`messageType`, `reason`, `originalEndpoint`) are clearly visible.
   - Capture screenshot to `<repo>/docs/assets/webui-dlq-selective.png`.
3. **`docs/assets/webui-rbac-auth.png`:**
   - Restart the temporary `ServiceBroker.Net.Service` with `ServiceBroker:Security:Management:Mode = ApiKey` (disposable throwaway SHA-256 hash) + `ReadOnlyMode = true`.
   - Reload `http://localhost:5000/` in fresh incognito/cleared-session state so the dark-mode **Authentication Required** modal (`#authOverlay`) renders cleanly over the blurred dashboard (demonstrating built-in RBAC / auth gating).
   - Capture screenshot to `<repo>/docs/assets/webui-rbac-auth.png`.
4. **Verification Assertions:**
   - `list_console_messages` reports `0` console errors and `0` CSP violations across all views.
   - `evaluate_script` confirms `0` inline `onclick`/`onchange` attributes in DOM.

### 3. Render `1280x640` Social Preview (`docs/assets/social-preview.png`)
- Create a temporary off-repo HTML canvas (in `<temp>/social-preview.html`, deleted immediately after capture) styled in ServiceBroker.NET's dark slate (`#0f172a`) + cyan (`#38bdf8`) palette with the exact SVG brand mark from `monitoring.html`, title **`ServiceBroker.NET`**, tagline **`Durable .NET 10 Messaging on Native SQL Server Service Broker`**, and 4 clean technical pills (**`MIT License`**, **`HTTP/2 gRPC`**, **`Zero SQL Creds on Clients`**, **`Built-in RBAC WebUI`**) — zero third-party trademarks.
- Open in Chrome DevTools MCP at exact `1280x640` viewport and capture via `take_screenshot` to `<repo>/docs/assets/social-preview.png`.

### 4. Clean Teardown
- Close browser pages (`close_page`), stop temporary `ServiceBroker.Net.Service` and synthetic client processes, stop & remove the disposable SQL Server container, and delete any temporary HTML template.

## Verification Gate
1. Confirm all 4 files exist in `docs/assets/`: `webui-overview-topology.png`, `webui-dlq-selective.png`, `webui-rbac-auth.png`, `social-preview.png`.
2. Visually inspect every saved PNG via `read_file` to verify crisp rendering, readable contrast, zero clipped text, zero real secrets/hostnames, file sizes `< 300 KB`, and exact `1280x640` dimensions on `social-preview.png`.
