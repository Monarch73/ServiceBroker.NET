using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.WebUi;

/// <summary>
/// Maps the embedded, unauthenticated Pipeline Monitoring &amp; Operations WebUI SPA at <c>/</c>
/// (<c>FR-048</c>, <c>OQ-08</c>, <c>ADR-012</c>, <c>NFR-011</c>).
/// </summary>
public static class MonitoringWebUiEndpoints
{
    private const string RootPath = "/";
    private const string HtmlContentType = "text/html; charset=utf-8";
    private const string XFrameOptionsHeader = "X-Frame-Options";
    private const string XFrameOptionsValue = "DENY";
    private const string XContentTypeOptionsHeader = "X-Content-Type-Options";
    private const string XContentTypeOptionsValue = "nosniff";
    private const string ReferrerPolicyHeader = "Referrer-Policy";
    private const string ReferrerPolicyValue = "no-referrer";
    private const string ContentSecurityPolicyHeader = "Content-Security-Policy";
    private const string ContentSecurityPolicyValue =
        "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";

    private const string WebUiHtml = """
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>ServiceBroker.NET — Pipeline Monitor &amp; Operations</title>
  <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='7' fill='%230f172a'/%3E%3Cpath d='M7 10h10l-3-3m3 3l-3 3M25 22H15l3-3m-3 3l3 3' stroke='%2338bdf8' stroke-width='2.4' fill='none' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E" />
  <style>
    :root {
      --bg: #0f172a; --surface: #1e293b; --surface-2: #0b1220; --border: #334155;
      --text: #e2e8f0; --muted: #94a3b8; --accent: #38bdf8; --ok: #22c55e;
      --warn: #f59e0b; --err: #ef4444; --radius: 10px;
    }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; background: var(--bg); color: var(--text); line-height: 1.45; }
    header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; padding: 14px 24px; background: var(--surface); border-bottom: 1px solid var(--border); }
    header h1 { margin: 0; font-size: 1.15rem; font-weight: 700; letter-spacing: 0.01em; display: flex; align-items: center; gap: 10px; }
    .badge { display: inline-flex; align-items: center; padding: 3px 10px; border-radius: 999px; font-size: 0.78rem; font-weight: 600; }
    .badge-ok { background: rgba(34,197,94,0.18); color: #4ade80; border: 1px solid rgba(34,197,94,0.4); }
    .badge-warn { background: rgba(245,158,11,0.18); color: #fbbf24; border: 1px solid rgba(245,158,11,0.4); }
    .badge-err { background: rgba(239,68,68,0.18); color: #f87171; border: 1px solid rgba(239,68,68,0.4); }
    .badge-info { background: rgba(56,189,248,0.16); color: #7dd3fc; border: 1px solid rgba(56,189,248,0.35); }
    .controls { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
    button, select, input { background: var(--surface-2); color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 12px; font-size: 0.85rem; }
    button { cursor: pointer; font-weight: 600; }
    button:hover:not(:disabled) { border-color: var(--accent); color: #fff; }
    button:disabled { opacity: 0.45; cursor: not-allowed; }
    button.primary { background: #0284c7; border-color: #38bdf8; color: #fff; }
    button.danger { background: #991b1b; border-color: #ef4444; color: #fff; }
    main { max-width: 1400px; margin: 0 auto; padding: 20px 24px 48px; }
    .banner { padding: 10px 14px; border-radius: var(--radius); margin-bottom: 16px; font-size: 0.86rem; display: flex; justify-content: space-between; align-items: center; gap: 12px; }
    .banner-info { background: rgba(56,189,248,0.1); border: 1px solid rgba(56,189,248,0.3); color: #bae6fd; }
    .banner-err { background: rgba(239,68,68,0.15); border: 1px solid rgba(239,68,68,0.45); color: #fecaca; font-weight: 600; }
    .kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr)); gap: 12px; margin-bottom: 18px; }
    .kpi { background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius); padding: 14px 16px; }
    .kpi .label { font-size: 0.76rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }
    .kpi .val { font-size: 1.45rem; font-weight: 700; margin-top: 4px; }
    .tabs { display: flex; gap: 6px; border-bottom: 1px solid var(--border); margin-bottom: 16px; flex-wrap: wrap; }
    .tab { padding: 8px 14px; border: 1px solid transparent; border-bottom: none; border-radius: 8px 8px 0 0; background: transparent; color: var(--muted); }
    .tab.active { background: var(--surface); border-color: var(--border); color: #fff; }
    .panel { display: none; }
    .panel.active { display: block; }
    .card { background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius); padding: 16px; margin-bottom: 16px; }
    .card h2 { margin: 0 0 12px; font-size: 1rem; font-weight: 600; }
    .card-header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 12px; }
    .card-header h2 { margin: 0; }
    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(460px, 100%), 1fr)); gap: 16px; }
    .table-wrap { width: 100%; overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; font-size: 0.84rem; }
    th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); vertical-align: top; }
    th { color: var(--muted); font-weight: 600; font-size: 0.76rem; text-transform: uppercase; white-space: nowrap; }
    .nowrap { white-space: nowrap; }
    .wrap-anywhere { overflow-wrap: anywhere; }
    pre { background: var(--surface-2); border: 1px solid var(--border); border-radius: 8px; padding: 12px; overflow: auto; max-height: 460px; font-size: 0.8rem; color: #cbd5e1; margin: 10px 0 0; }
    #pipelineSvg { width: 100%; height: auto; display: block; background: var(--surface-2); border: 1px solid var(--border); border-radius: 8px; }
    .muted { color: var(--muted); font-size: 0.83rem; }
    .row-actions { display: flex; gap: 6px; flex-wrap: wrap; align-items: center; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.8rem; }
  </style>
</head>
<body>
  <header>
    <h1>
      <span>ServiceBroker.NET</span>
      <span id="healthBadge" class="badge badge-info">Loading...</span>
      <span id="modeBadge" class="badge badge-info" style="display:none"></span>
    </h1>
    <div class="controls">
      <span id="sqlTargetLabel" class="muted mono"></span>
      <label class="muted"><input type="checkbox" id="autoRefresh" checked /> Auto-refresh (5s)</label>
      <button onclick="refreshAll()" class="primary">Refresh Now</button>
      <a href="/openapi/v1.json" target="_blank" style="color:var(--accent);font-size:0.84rem;text-decoration:none;">OpenAPI</a>
    </div>
  </header>

  <main>
    <div id="disabledAlert" class="banner banner-err" style="display:none"></div>
    <div class="banner banner-info">
      <span id="redactionNotice">Metadata-only mode active (NFR-011): raw message payloads are redacted by default. Internal network access only (ADR-012).</span>
      <span id="lastUpdated" class="muted"></span>
    </div>

    <div class="kpi-grid">
      <div class="kpi"><div class="label">Endpoints</div><div class="val" id="kpiEndpoints">-</div></div>
      <div class="kpi"><div class="label">Queued Messages</div><div class="val" id="kpiQueued">-</div></div>
      <div class="kpi"><div class="label">Dead-Lettered</div><div class="val" id="kpiDlq">-</div></div>
      <div class="kpi"><div class="label">Retry Queue</div><div class="val" id="kpiRetry">-</div></div>
      <div class="kpi"><div class="label">gRPC Clients</div><div class="val" id="kpiStreams">-</div></div>
      <div class="kpi"><div class="label">SQL Workers</div><div class="val" id="kpiWorkers">-</div></div>
    </div>

    <div class="tabs" role="tablist" aria-label="Pipeline Monitoring Sections">
      <button id="tab-btn-overview" class="tab active" role="tab" aria-selected="true" aria-controls="tab-overview" data-tab="overview" onclick="switchTab('overview')">Pipeline Overview</button>
      <button id="tab-btn-dlq" class="tab" role="tab" aria-selected="false" aria-controls="tab-dlq" data-tab="dlq" onclick="switchTab('dlq')">Dead-Letter Queues</button>
      <button id="tab-btn-subscriptions" class="tab" role="tab" aria-selected="false" aria-controls="tab-subscriptions" data-tab="subscriptions" onclick="switchTab('subscriptions')">Subscriptions</button>
      <button id="tab-btn-topology" class="tab" role="tab" aria-selected="false" aria-controls="tab-topology" data-tab="topology" onclick="switchTab('topology')">Topology &amp; T-SQL Export</button>
      <button id="tab-btn-admin" class="tab" role="tab" aria-selected="false" aria-controls="tab-admin" data-tab="admin" onclick="switchTab('admin')">Admin Operations</button>
    </div>

    <section id="tab-overview" class="panel active" role="tabpanel" aria-labelledby="tab-btn-overview">
      <div class="card">
        <h2>Live Message Pipeline Topology</h2>
        <svg id="pipelineSvg" viewBox="0 0 1120 212" preserveAspectRatio="xMidYMid meet" role="img" aria-label="Live Message Pipeline Topology"></svg>
      </div>
      <div class="card">
        <h2>Receive Endpoints &amp; Native Queues</h2>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Endpoint</th><th>Status</th><th>Queue</th><th>Depth</th><th>DLQ</th><th>DLQ Depth</th><th>Batches</th><th>Actions</th></tr></thead>
            <tbody id="endpointsBody"></tbody>
          </table>
        </div>
      </div>
      <div class="grid-2">
        <div class="card">
          <h2>Connected gRPC Client Streams</h2>
          <div class="table-wrap">
            <table>
              <thead><tr><th>Endpoint</th><th>Application</th><th>Client Instance</th><th>Credits</th><th>Batch</th></tr></thead>
              <tbody id="clientsBody"></tbody>
            </table>
          </div>
        </div>
        <div class="card">
          <h2>sys.conversation_endpoints Histogram</h2>
          <div class="table-wrap">
            <table>
              <thead><tr><th>State</th><th>Description</th><th>Count</th></tr></thead>
              <tbody id="convBody"></tbody>
            </table>
          </div>
        </div>
      </div>
      <div class="card">
        <h2>sys.transmission_queue Errors</h2>
        <div class="table-wrap">
          <table>
            <thead><tr><th>To Service</th><th>Message Type</th><th>Enqueued (UTC)</th><th>Status</th></tr></thead>
            <tbody id="txErrorsBody"></tbody>
          </table>
        </div>
      </div>
    </section>

    <section id="tab-dlq" class="panel" role="tabpanel" aria-labelledby="tab-btn-dlq">
      <div class="card">
        <div class="card-header">
          <h2>Dead-Letter Queue Inspector &amp; Operations</h2>
          <div class="row-actions">
            <select id="dlqEndpointSelect" aria-label="Dead-letter endpoint" onchange="loadDlq(false)"></select>
            <button onclick="loadDlq(false)" class="primary">Peek DLQ</button>
            <button id="btnReplayAll" onclick="replayDlq()">Replay Up To 50</button>
            <button id="btnPurgeDlq" onclick="purgeDlq()" class="danger">Purge DLQ</button>
          </div>
        </div>
        <div id="dlqActionNotice" class="banner banner-info" role="status" aria-live="polite" style="display:none;margin-bottom:10px;"></div>
        <div id="dlqStatus" class="muted" style="margin-bottom:8px;"></div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Message ID</th><th>Type</th><th>Reason</th><th>Exception</th><th>Retries</th><th>Dead-Lettered (UTC)</th><th>Payload</th></tr></thead>
            <tbody id="dlqBody"></tbody>
          </table>
        </div>
      </div>
    </section>

    <section id="tab-subscriptions" class="panel" role="tabpanel" aria-labelledby="tab-btn-subscriptions">
      <div class="card">
        <h2>Durable Pub/Sub Subscriptions ([sb].[Subscriptions])</h2>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Message Type URN</th><th>Endpoint</th><th>Subscriber Service</th><th>Last Seen (UTC)</th><th>Action</th></tr></thead>
            <tbody id="subsBody"></tbody>
          </table>
        </div>
      </div>
    </section>

    <section id="tab-topology" class="panel" role="tabpanel" aria-labelledby="tab-btn-topology">
      <div class="card">
        <div class="card-header">
          <h2>Idempotent T-SQL Deployment Script &amp; Live Validation</h2>
          <div class="row-actions">
            <input id="grantRoleInput" aria-label="Optional SQL database role" placeholder="Optional role (e.g. sb_service_runtime)" style="width:260px" />
            <button onclick="loadTopologyScript()" class="primary">Export T-SQL Script</button>
            <button onclick="validateTopology()">Run ValidateOnly Audit</button>
          </div>
        </div>
        <div id="validateOutput" class="muted" role="status" aria-live="polite"></div>
        <pre id="scriptOutput">-- Click "Export T-SQL Script" to generate credential-free idempotent DDL.</pre>
      </div>
    </section>

    <section id="tab-admin" class="panel" role="tabpanel" aria-labelledby="tab-btn-admin">
      <div class="card">
        <h2>Gated Administrative Orphaned Dialog Cleanup (ADR-003 / ADR-012)</h2>
        <p class="muted">Requires <code>ManagementOptions.AllowAdministrativeDialogCleanup = true</code>, <code>confirmForce = true</code>, and <code>olderThanMinutes &gt; 0</code>. Automated messaging runtime never invokes <code>WITH CLEANUP</code>.</p>
        <div class="row-actions">
          <label class="muted">Older than (minutes): <input id="cleanupMinutes" type="number" min="1" value="60" style="width:90px" /></label>
          <label class="muted"><input id="cleanupConfirm" type="checkbox" /> I confirm forced cleanup</label>
          <button id="btnCleanup" onclick="runDialogCleanup()" class="danger">Execute Cleanup</button>
        </div>
        <div id="cleanupOutput" class="muted" role="status" aria-live="polite" style="margin-top:10px"></div>
      </div>
    </section>
  </main>

  <script>
    let lastOverview = null;
    const DEAD_LETTER_REASONS = {
      1: 'RetryExhausted',
      2: 'NonRetryableException',
      3: 'DeserializationFailed',
      4: 'UnhandledMessageType',
      5: 'MessageExpired',
      6: 'PoisonMessageQuarantined'
    };
    function esc(v) { return String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
    function formatReason(r) {
      if (typeof r === 'number' && DEAD_LETTER_REASONS[r]) return DEAD_LETTER_REASONS[r];
      if (typeof r === 'string' && /^\d+$/.test(r) && DEAD_LETTER_REASONS[Number(r)]) return DEAD_LETTER_REASONS[Number(r)];
      return String(r ?? 'Unknown');
    }
    async function readJsonSafe(res) {
      const text = await res.text();
      if (!text) return {};
      try { return JSON.parse(text); } catch { return { error: text }; }
    }
    function formatApiError(d, status) {
      return (d && (d.detail || d.error || d.title)) || ('HTTP ' + status);
    }
    function setDlqNotice(message, isError) {
      const el = document.getElementById('dlqActionNotice');
      if (!message) { el.style.display = 'none'; el.textContent = ''; return; }
      el.className = 'banner ' + (isError ? 'banner-err' : 'banner-info');
      el.textContent = message;
      el.style.display = 'flex';
    }
    function switchTab(name) {
      document.querySelectorAll('.tab').forEach(b => {
        const active = b.dataset.tab === name;
        b.classList.toggle('active', active);
        b.setAttribute('aria-selected', active ? 'true' : 'false');
      });
      document.querySelectorAll('.panel').forEach(p => p.classList.toggle('active', p.id === 'tab-' + name));
      if (name === 'dlq') loadDlq(false);
    }
    async function refreshAll() {
      try {
        const res = await fetch('/api/v1/diagnostics/overview');
        if (!res.ok) throw new Error('HTTP ' + res.status);
        const data = await res.json();
        lastOverview = data;
        renderOverview(data);
      } catch (e) {
        document.getElementById('healthBadge').className = 'badge badge-err';
        document.getElementById('healthBadge').textContent = 'Error: ' + e.message;
      }
    }
    function renderOverview(d) {
      const hb = document.getElementById('healthBadge');
      hb.textContent = d.healthStatus;
      hb.className = 'badge ' + (d.healthStatus === 'Healthy' ? 'badge-ok' : d.healthStatus === 'Degraded' ? 'badge-warn' : 'badge-err');
      const mb = document.getElementById('modeBadge');
      if (d.readOnlyMode) { mb.style.display = 'inline-flex'; mb.textContent = 'Read-Only Mode'; } else { mb.style.display = 'none'; }
      document.getElementById('sqlTargetLabel').textContent = d.sqlTarget + ' [' + d.schemaName + ']';
      document.getElementById('lastUpdated').textContent = 'Updated: ' + new Date(d.generatedAtUtc).toLocaleTimeString();
      document.getElementById('redactionNotice').textContent = d.payloadInspectionEnabled
        ? 'WARNING: Payload inspection is ENABLED (ManagementOptions.EnablePayloadInspection = true).'
        : 'Metadata-only mode active (NFR-011): raw message payloads are redacted by default. Internal network access only (ADR-012).';

      const disabled = (d.endpoints || []).filter(e => !e.isReceiveEnabled || e.isFlaggedDisabled);
      const alertEl = document.getElementById('disabledAlert');
      if (disabled.length > 0) {
        alertEl.style.display = 'flex';
        alertEl.textContent = 'CRITICAL: Disabled queue(s) detected (is_receive_enabled = 0): ' + disabled.map(e => e.queueName).join(', ');
      } else {
        alertEl.style.display = 'none';
      }

      const totalQ = (d.endpoints || []).reduce((s, e) => s + e.queueDepth, 0);
      const totalDlq = (d.endpoints || []).reduce((s, e) => s + e.deadLetterDepth, 0);
      document.getElementById('kpiEndpoints').textContent = (d.endpoints || []).length;
      document.getElementById('kpiQueued').textContent = totalQ;
      document.getElementById('kpiDlq').textContent = totalDlq;
      document.getElementById('kpiRetry').textContent = d.retryQueueDepth;
      document.getElementById('kpiStreams').textContent = d.activeGrpcStreams;
      document.getElementById('kpiWorkers').textContent = d.activeSqlWorkers;

      const epBody = document.getElementById('endpointsBody');
      epBody.innerHTML = (d.endpoints || []).length === 0
        ? '<tr><td colspan="8" class="muted">No receive endpoints provisioned yet.</td></tr>'
        : d.endpoints.map(e => `<tr>
            <td class="mono nowrap">${esc(e.endpointName)}</td>
            <td class="nowrap"><span class="badge ${e.isReceiveEnabled && !e.isFlaggedDisabled ? 'badge-ok' : 'badge-err'}">${e.isReceiveEnabled && !e.isFlaggedDisabled ? 'Enabled' : 'DISABLED'}</span></td>
            <td class="mono nowrap">${esc(e.queueName)}</td>
            <td class="nowrap">${e.queueDepth}</td>
            <td class="mono nowrap">${esc(e.deadLetterQueueName)}</td>
            <td class="nowrap">${e.deadLetterDepth > 0 ? '<span class="badge badge-warn">' + e.deadLetterDepth + '</span>' : '0'}</td>
            <td class="nowrap">${e.receiveBatchCount}</td>
            <td class="nowrap"><button data-action="inspect-dlq" data-endpoint="${esc(e.endpointName)}">Inspect DLQ</button></td>
          </tr>`).join('');

      const sel = document.getElementById('dlqEndpointSelect');
      const prev = sel.value;
      sel.innerHTML = (d.endpoints || []).map(e => `<option value="${esc(e.endpointName)}">${esc(e.endpointName)} (DLQ: ${e.deadLetterDepth})</option>`).join('');
      if (prev && (d.endpoints || []).some(e => e.endpointName === prev)) sel.value = prev;

      document.getElementById('btnReplayAll').disabled = d.readOnlyMode;
      document.getElementById('btnPurgeDlq').disabled = d.readOnlyMode;
      document.getElementById('btnCleanup').disabled = d.readOnlyMode || !d.allowAdministrativeDialogCleanup;

      document.getElementById('clientsBody').innerHTML = (d.connectedClients || []).length === 0
        ? '<tr><td colspan="5" class="muted">No active gRPC consumer streams connected.</td></tr>'
        : d.connectedClients.map(c => `<tr>
            <td class="mono nowrap">${esc(c.endpointName)}</td>
            <td class="nowrap">${esc(c.applicationName)}</td>
            <td class="mono nowrap" title="${esc(c.clientInstanceId)}">${esc(c.clientInstanceId)}</td>
            <td class="nowrap">${c.initialCredits}</td>
            <td class="nowrap">${c.receiveBatchSize}</td>
          </tr>`).join('');

      document.getElementById('convBody').innerHTML = (d.conversationStates || []).length === 0
        ? '<tr><td colspan="3" class="muted">No conversation endpoint rows (or VIEW DATABASE STATE restricted).</td></tr>'
        : d.conversationStates.map(s => `<tr><td class="mono nowrap">${esc(s.state)}</td><td class="nowrap">${esc(s.stateDescription)}</td><td class="nowrap">${s.count}</td></tr>`).join('');

      document.getElementById('txErrorsBody').innerHTML = (d.transmissionQueueErrors || []).length === 0
        ? '<tr><td colspan="4" class="muted">No sys.transmission_queue errors.</td></tr>'
        : d.transmissionQueueErrors.map(t => `<tr><td class="mono nowrap">${esc(t.toServiceName)}</td><td class="mono nowrap">${esc(t.messageTypeName)}</td><td class="mono nowrap">${esc(t.enqueueTimeUtc)}</td><td class="wrap-anywhere">${esc(t.transmissionStatus)}</td></tr>`).join('');

      document.getElementById('subsBody').innerHTML = (d.subscriptions || []).length === 0
        ? '<tr><td colspan="5" class="muted">No durable subscriptions registered.</td></tr>'
        : d.subscriptions.map(s => `<tr>
            <td class="mono nowrap">${esc(s.messageType)}</td>
            <td class="mono nowrap">${esc(s.endpointName)}</td>
            <td class="mono nowrap">${esc(s.subscriberService)}</td>
            <td class="mono nowrap">${esc(s.lastSeenAtUtc)}</td>
            <td class="nowrap"><button ${d.readOnlyMode ? 'disabled' : ''} data-action="retire-sub" data-message-type="${esc(s.messageType)}" data-subscriber-service="${esc(s.subscriberService)}" class="danger">Retire</button></td>
          </tr>`).join('');

      renderPipelineSvg(d);
    }

    function renderPipelineSvg(d) {
      const svg = document.getElementById('pipelineSvg');
      const eps = d.endpoints || [];
      const h = Math.max(212, 44 + eps.length * 68);
      svg.setAttribute('viewBox', `0 0 1120 ${h}`);
      let out = `<defs>
        <marker id="arr-sky" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#38bdf8"/></marker>
        <marker id="arr-warn" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#f59e0b"/></marker>
        <marker id="arr-muted" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#64748b"/></marker>
      </defs>`;
      out += `<rect x="24" y="26" width="200" height="68" rx="10" fill="#1e293b" stroke="#38bdf8" stroke-width="1.5"/>
              <text x="124" y="54" fill="#e2e8f0" font-size="13" font-weight="700" text-anchor="middle">gRPC Broker Service</text>
              <text x="124" y="75" fill="#94a3b8" font-size="11" text-anchor="middle">Streams: ${d.activeGrpcStreams} | Workers: ${d.activeSqlWorkers}</text>`;
      out += `<line x1="124" y1="94" x2="124" y2="126" stroke="#f59e0b" stroke-width="1.4" stroke-dasharray="4 3" marker-start="url(#arr-warn)" marker-end="url(#arr-warn)"/>`;
      out += `<rect x="24" y="128" width="200" height="58" rx="10" fill="#1e293b" stroke="#f59e0b" stroke-width="1.2"/>
              <text x="124" y="153" fill="#fbbf24" font-size="12" font-weight="600" text-anchor="middle">DialogTimer Retry Queue</text>
              <text x="124" y="172" fill="#94a3b8" font-size="11" text-anchor="middle">[${esc(d.schemaName)}].[q_retry] (${d.retryQueueDepth})</text>`;

      eps.forEach((ep, idx) => {
        const y = 26 + idx * 68;
        const midY = y + 25;
        const stroke = ep.isReceiveEnabled && !ep.isFlaggedDisabled ? '#22c55e' : '#ef4444';
        const epClients = (d.connectedClients || []).filter(c => c.endpointName.toLowerCase() === ep.endpointName.toLowerCase()).length;
        const consumerColor = epClients > 0 ? '#38bdf8' : '#64748b';
        const consumerMarker = epClients > 0 ? 'url(#arr-sky)' : 'url(#arr-muted)';
        const dlqColor = ep.deadLetterDepth > 0 ? '#f59e0b' : '#475569';
        const dlqMarker = ep.deadLetterDepth > 0 ? 'url(#arr-warn)' : 'url(#arr-muted)';

        out += `<line x1="224" y1="60" x2="296" y2="${midY}" stroke="#38bdf8" stroke-width="1.4" marker-end="url(#arr-sky)"/>`;
        out += `<rect x="298" y="${y}" width="284" height="50" rx="8" fill="#1e293b" stroke="${stroke}" stroke-width="1.4"/>
                <text x="312" y="${y + 21}" fill="#e2e8f0" font-size="12" font-weight="700">${esc(ep.endpointName)}</text>
                <text x="312" y="${y + 39}" fill="#94a3b8" font-size="11">${esc(ep.queueName)} | depth: ${ep.queueDepth}</text>`;

        out += `<line x1="582" y1="${midY}" x2="654" y2="${midY}" stroke="${consumerColor}" stroke-width="1.4" ${epClients === 0 ? 'stroke-dasharray="4 3"' : ''} marker-end="${consumerMarker}"/>`;
        out += `<rect x="656" y="${y}" width="174" height="50" rx="8" fill="#1e293b" stroke="${consumerColor}" stroke-width="1.2"/>
                <text x="743" y="${y + 21}" fill="${epClients > 0 ? '#7dd3fc' : '#94a3b8'}" font-size="11" font-weight="600" text-anchor="middle">Consumers: ${epClients}</text>
                <text x="743" y="${y + 39}" fill="#94a3b8" font-size="10" text-anchor="middle">gRPC Stream</text>`;

        out += `<line x1="830" y1="${midY}" x2="902" y2="${midY}" stroke="${dlqColor}" stroke-width="1.3" stroke-dasharray="4 3" marker-end="${dlqMarker}"/>`;
        out += `<text x="866" y="${midY - 6}" fill="#94a3b8" font-size="9" text-anchor="middle">fault</text>`;
        out += `<rect x="904" y="${y}" width="192" height="50" rx="8" fill="#1e293b" stroke="${dlqColor}" stroke-width="1.2"/>
                <text x="1000" y="${y + 21}" fill="#e2e8f0" font-size="11" font-weight="600" text-anchor="middle">DLQ (${ep.deadLetterDepth})</text>
                <text x="1000" y="${y + 39}" fill="#94a3b8" font-size="10" text-anchor="middle">${esc(ep.deadLetterQueueName)}</text>`;
      });
      svg.innerHTML = out;
    }

    function openDlq(ep) { document.getElementById('dlqEndpointSelect').value = ep; switchTab('dlq'); }
    async function loadDlq(preserveActionNotice = false) {
      if (!preserveActionNotice) setDlqNotice('', false);
      const ep = document.getElementById('dlqEndpointSelect').value;
      if (!ep) { document.getElementById('dlqBody').innerHTML = '<tr><td colspan="7" class="muted">Select an endpoint.</td></tr>'; return; }
      try {
        const res = await fetch(`/api/v1/endpoints/${encodeURIComponent(ep)}/dlq?maxCount=50`);
        const d = await readJsonSafe(res);
        if (!res.ok) {
          setDlqNotice('Peek error: ' + formatApiError(d, res.status), true);
          return;
        }
        document.getElementById('dlqStatus').textContent = `Showing ${d.count} dead-letter entry(ies) for '${d.endpointName}' (payload inspection: ${d.payloadInspectionEnabled ? 'ON' : 'REDACTED'}).`;
        document.getElementById('dlqBody').innerHTML = (d.messages || []).length === 0
          ? '<tr><td colspan="7" class="muted">Dead-letter queue is empty.</td></tr>'
          : d.messages.map(m => `<tr>
              <td class="mono nowrap">${esc(m.messageId || '(corrupt)')}</td>
              <td class="mono wrap-anywhere">${esc(m.messageType || '-')}</td>
              <td class="nowrap"><span class="badge badge-warn">${esc(formatReason(m.reason))}</span></td>
              <td class="wrap-anywhere"><div class="mono">${esc(m.exceptionType)}</div><div class="muted">${esc(m.faultMessage)}</div></td>
              <td class="nowrap">${m.retryAttempts}/${m.redeliveryAttempts}</td>
              <td class="mono nowrap">${esc(m.deadLetteredAtUtc)}</td>
              <td class="mono wrap-anywhere">${m.payloadRedacted ? '<span class="muted">[REDACTED]</span>' : esc(m.payload ? JSON.stringify(m.payload) : m.rawBodyBase64 || '')}</td>
            </tr>`).join('');
      } catch (e) {
        setDlqNotice('Peek failed: ' + e.message, true);
      }
    }
    async function replayDlq() {
      const ep = document.getElementById('dlqEndpointSelect').value;
      if (!ep) return;
      try {
        const res = await fetch(`/api/v1/endpoints/${encodeURIComponent(ep)}/dlq/replay`, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ maxCount: 50 }) });
        const d = await readJsonSafe(res);
        setDlqNotice(res.ok ? `Replayed ${d.replayedCount} message(s), skipped ${d.skippedUnparseableCount} unparseable.` : ('Replay error: ' + formatApiError(d, res.status)), !res.ok);
        await refreshAll();
        await loadDlq(true);
      } catch (e) {
        setDlqNotice('Replay failed: ' + e.message, true);
      }
    }
    async function purgeDlq() {
      const ep = document.getElementById('dlqEndpointSelect').value;
      if (!ep || !confirm(`Permanently purge DLQ for '${ep}'?`)) return;
      try {
        const res = await fetch(`/api/v1/endpoints/${encodeURIComponent(ep)}/dlq`, { method: 'DELETE', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ confirm: true, maxCount: 500 }) });
        const d = await readJsonSafe(res);
        setDlqNotice(res.ok ? `Purged ${d.purgedCount} DLQ message(s).` : ('Purge error: ' + formatApiError(d, res.status)), !res.ok);
        await refreshAll();
        await loadDlq(true);
      } catch (e) {
        setDlqNotice('Purge failed: ' + e.message, true);
      }
    }
    async function deleteSub(mt, svc) {
      if (!confirm(`Retire subscription ${mt} -> ${svc}?`)) return;
      try {
        const res = await fetch('/api/v1/subscriptions', { method: 'DELETE', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ messageType: mt, subscriberService: svc }) });
        if (!res.ok) {
          const d = await readJsonSafe(res);
          alert('Retire subscription failed: ' + formatApiError(d, res.status));
          return;
        }
        await refreshAll();
      } catch (e) {
        alert('Retire subscription failed: ' + e.message);
      }
    }
    async function loadTopologyScript() {
      const role = document.getElementById('grantRoleInput').value.trim();
      const qs = role ? '?grantRole=' + encodeURIComponent(role) : '';
      try {
        const res = await fetch('/api/v1/topology/script' + qs);
        const d = await readJsonSafe(res);
        document.getElementById('scriptOutput').textContent = res.ok ? d.script : ('Error: ' + formatApiError(d, res.status));
      } catch (e) {
        document.getElementById('scriptOutput').textContent = 'Error: ' + e.message;
      }
    }
    async function validateTopology() {
      try {
        const res = await fetch('/api/v1/topology/validate', { method: 'POST' });
        const d = await readJsonSafe(res);
        if (!res.ok) {
          document.getElementById('validateOutput').textContent = 'Validation error: ' + formatApiError(d, res.status);
          return;
        }
        document.getElementById('validateOutput').textContent = d.isValid
          ? `VALID (DB: ${d.databaseName}, Schema v${d.schemaVersion})`
          : `INVALID — Missing: ${(d.missingObjects || []).join(', ')} | Errors: ${(d.errors || []).join('; ')}`;
      } catch (e) {
        document.getElementById('validateOutput').textContent = 'Validation failed: ' + e.message;
      }
    }
    async function runDialogCleanup() {
      const mins = parseInt(document.getElementById('cleanupMinutes').value, 10) || 0;
      const confirmForce = document.getElementById('cleanupConfirm').checked;
      try {
        const res = await fetch('/api/v1/admin/cleanup-dialogs', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ confirmForce, olderThanMinutes: mins, maxDialogs: 100 }) });
        const d = await readJsonSafe(res);
        document.getElementById('cleanupOutput').textContent = res.ok ? `Cleaned up ${d.cleanedUpCount} orphaned dialog(s).` : ('Blocked: ' + formatApiError(d, res.status));
        await refreshAll();
      } catch (e) {
        document.getElementById('cleanupOutput').textContent = 'Cleanup failed: ' + e.message;
      }
    }
    document.addEventListener('click', (ev) => {
      const btn = ev.target.closest('button[data-action]');
      if (!btn) return;
      if (btn.dataset.action === 'inspect-dlq') openDlq(btn.dataset.endpoint);
      else if (btn.dataset.action === 'retire-sub') deleteSub(btn.dataset.messageType, btn.dataset.subscriberService);
    });
    refreshAll();
    setInterval(() => { if (document.getElementById('autoRefresh').checked) refreshAll(); }, 5000);
  </script>
</body>
</html>
""";

    /// <summary>
    /// Maps <c>GET /</c> returning the self-contained Pipeline Monitoring &amp; Operations WebUI when
    /// <see cref="ManagementOptions.EnableWebUi"/> is <see langword="true"/>.
    /// </summary>
    public static IEndpointRouteBuilder MapServiceBrokerWebUi(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        endpoints.MapGet(RootPath, (HttpContext httpContext, IOptions<ManagementOptions>? options) =>
        {
            ManagementOptions opts = options?.Value ?? new ManagementOptions();
            if (!opts.EnableWebUi)
            {
                return Results.NotFound();
            }

            httpContext.Response.Headers[XFrameOptionsHeader] = XFrameOptionsValue;
            httpContext.Response.Headers[XContentTypeOptionsHeader] = XContentTypeOptionsValue;
            httpContext.Response.Headers[ReferrerPolicyHeader] = ReferrerPolicyValue;
            httpContext.Response.Headers[ContentSecurityPolicyHeader] = ContentSecurityPolicyValue;

            return Results.Content(WebUiHtml, HtmlContentType);
        })
        .ExcludeFromDescription();

        return endpoints;
    }
}
