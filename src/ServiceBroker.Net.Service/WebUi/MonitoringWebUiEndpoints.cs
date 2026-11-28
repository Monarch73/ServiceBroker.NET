using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service;

/// <summary>
/// Maps the embedded, unauthenticated Pipeline Monitoring &amp; Operations WebUI SPA at <c>/</c>
/// (<c>FR-048</c>, <c>OQ-08</c>, <c>ADR-012</c>, <c>NFR-011</c>).
/// </summary>
public static class MonitoringWebUiEndpoints
{
    /// <summary>
    /// Maps <c>GET /</c> returning the self-contained Pipeline Monitoring &amp; Operations WebUI when
    /// <see cref="ManagementOptions.EnableWebUi"/> is <see langword="true"/>.
    /// </summary>
    public static IEndpointRouteBuilder MapServiceBrokerWebUi(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        endpoints.MapGet("/", (IOptions<ManagementOptions>? options) =>
        {
            ManagementOptions opts = options?.Value ?? new ManagementOptions();
            if (!opts.EnableWebUi)
            {
                return Results.NotFound();
            }

            return Results.Content(WebUiHtml, "text/html; charset=utf-8");
        })
        .ExcludeFromDescription();

        return endpoints;
    }

    private const string WebUiHtml = """
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>ServiceBroker.NET — Pipeline Monitor &amp; Operations</title>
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
    .card h2 { margin: 0 0 12px; font-size: 1rem; font-weight: 600; display: flex; align-items: center; justify-content: space-between; }
    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 16px; }
    table { width: 100%; border-collapse: collapse; font-size: 0.84rem; }
    th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); vertical-align: top; }
    th { color: var(--muted); font-weight: 600; font-size: 0.76rem; text-transform: uppercase; }
    pre { background: var(--surface-2); border: 1px solid var(--border); border-radius: 8px; padding: 12px; overflow: auto; max-height: 460px; font-size: 0.8rem; color: #cbd5e1; margin: 10px 0 0; }
    #pipelineSvg { width: 100%; min-height: 220px; background: var(--surface-2); border: 1px solid var(--border); border-radius: 8px; }
    .muted { color: var(--muted); font-size: 0.83rem; }
    .row-actions { display: flex; gap: 6px; flex-wrap: wrap; }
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

    <div class="tabs">
      <button class="tab active" data-tab="overview" onclick="switchTab('overview')">Pipeline Overview</button>
      <button class="tab" data-tab="dlq" onclick="switchTab('dlq')">Dead-Letter Queues</button>
      <button class="tab" data-tab="subscriptions" onclick="switchTab('subscriptions')">Subscriptions</button>
      <button class="tab" data-tab="topology" onclick="switchTab('topology')">Topology &amp; T-SQL Export</button>
      <button class="tab" data-tab="admin" onclick="switchTab('admin')">Admin Operations</button>
    </div>

    <section id="tab-overview" class="panel active">
      <div class="card">
        <h2>Live Message Pipeline Topology</h2>
        <svg id="pipelineSvg" viewBox="0 0 1120 260" preserveAspectRatio="xMidYMid meet"></svg>
      </div>
      <div class="card">
        <h2>Receive Endpoints &amp; Native Queues</h2>
        <table>
          <thead><tr><th>Endpoint</th><th>Status</th><th>Queue</th><th>Depth</th><th>DLQ</th><th>DLQ Depth</th><th>Batches</th><th>Actions</th></tr></thead>
          <tbody id="endpointsBody"></tbody>
        </table>
      </div>
      <div class="grid-2">
        <div class="card">
          <h2>Connected gRPC Client Streams</h2>
          <table>
            <thead><tr><th>Endpoint</th><th>Application</th><th>Client Instance</th><th>Credits</th><th>Batch</th></tr></thead>
            <tbody id="clientsBody"></tbody>
          </table>
        </div>
        <div class="card">
          <h2>sys.conversation_endpoints Histogram</h2>
          <table>
            <thead><tr><th>State</th><th>Description</th><th>Count</th></tr></thead>
            <tbody id="convBody"></tbody>
          </table>
        </div>
      </div>
      <div class="card">
        <h2>sys.transmission_queue Errors</h2>
        <table>
          <thead><tr><th>To Service</th><th>Message Type</th><th>Enqueued (UTC)</th><th>Status</th></tr></thead>
          <tbody id="txErrorsBody"></tbody>
        </table>
      </div>
    </section>

    <section id="tab-dlq" class="panel">
      <div class="card">
        <h2>
          <span>Dead-Letter Queue Inspector &amp; Operations</span>
          <span class="row-actions">
            <select id="dlqEndpointSelect"></select>
            <button onclick="loadDlq()" class="primary">Peek DLQ</button>
            <button id="btnReplayAll" onclick="replayDlq()">Replay Up To 50</button>
            <button id="btnPurgeDlq" onclick="purgeDlq()" class="danger">Purge DLQ</button>
          </span>
        </h2>
        <div id="dlqStatus" class="muted"></div>
        <table>
          <thead><tr><th>Message ID</th><th>Type</th><th>Reason</th><th>Exception</th><th>Retries</th><th>Dead-Lettered (UTC)</th><th>Payload</th></tr></thead>
          <tbody id="dlqBody"></tbody>
        </table>
      </div>
    </section>

    <section id="tab-subscriptions" class="panel">
      <div class="card">
        <h2>Durable Pub/Sub Subscriptions ([sb].[Subscriptions])</h2>
        <table>
          <thead><tr><th>Message Type URN</th><th>Endpoint</th><th>Subscriber Service</th><th>Last Seen (UTC)</th><th>Action</th></tr></thead>
          <tbody id="subsBody"></tbody>
        </table>
      </div>
    </section>

    <section id="tab-topology" class="panel">
      <div class="card">
        <h2>
          <span>Idempotent T-SQL Deployment Script &amp; Live Validation</span>
          <span class="row-actions">
            <input id="grantRoleInput" placeholder="Optional role (e.g. sb_service_runtime)" style="width:260px" />
            <button onclick="loadTopologyScript()" class="primary">Export T-SQL Script</button>
            <button onclick="validateTopology()">Run ValidateOnly Audit</button>
          </span>
        </h2>
        <div id="validateOutput" class="muted"></div>
        <pre id="scriptOutput">-- Click "Export T-SQL Script" to generate credential-free idempotent DDL.</pre>
      </div>
    </section>

    <section id="tab-admin" class="panel">
      <div class="card">
        <h2>Gated Administrative Orphaned Dialog Cleanup (ADR-003 / ADR-012)</h2>
        <p class="muted">Requires <code>ManagementOptions.AllowAdministrativeDialogCleanup = true</code>, <code>confirmForce = true</code>, and <code>olderThanMinutes &gt; 0</code>. Automated messaging runtime never invokes <code>WITH CLEANUP</code>.</p>
        <div class="row-actions">
          <label class="muted">Older than (minutes): <input id="cleanupMinutes" type="number" min="1" value="60" style="width:90px" /></label>
          <label class="muted"><input id="cleanupConfirm" type="checkbox" /> I confirm forced cleanup</label>
          <button id="btnCleanup" onclick="runDialogCleanup()" class="danger">Execute Cleanup</button>
        </div>
        <div id="cleanupOutput" class="muted" style="margin-top:10px"></div>
      </div>
    </section>
  </main>

  <script>
    let lastOverview = null;
    function esc(v) { return String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
    function switchTab(name) {
      document.querySelectorAll('.tab').forEach(b => b.classList.toggle('active', b.dataset.tab === name));
      document.querySelectorAll('.panel').forEach(p => p.classList.toggle('active', p.id === 'tab-' + name));
      if (name === 'dlq') loadDlq();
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
            <td class="mono">${esc(e.endpointName)}</td>
            <td><span class="badge ${e.isReceiveEnabled && !e.isFlaggedDisabled ? 'badge-ok' : 'badge-err'}">${e.isReceiveEnabled && !e.isFlaggedDisabled ? 'Enabled' : 'DISABLED'}</span></td>
            <td class="mono">${esc(e.queueName)}</td>
            <td>${e.queueDepth}</td>
            <td class="mono">${esc(e.deadLetterQueueName)}</td>
            <td>${e.deadLetterDepth > 0 ? '<span class="badge badge-warn">' + e.deadLetterDepth + '</span>' : '0'}</td>
            <td>${e.receiveBatchCount}</td>
            <td><button onclick="openDlq('${esc(e.endpointName)}')">Inspect DLQ</button></td>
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
        : d.connectedClients.map(c => `<tr><td class="mono">${esc(c.endpointName)}</td><td>${esc(c.applicationName)}</td><td class="mono">${esc(c.clientInstanceId)}</td><td>${c.initialCredits}</td><td>${c.receiveBatchSize}</td></tr>`).join('');

      document.getElementById('convBody').innerHTML = (d.conversationStates || []).length === 0
        ? '<tr><td colspan="3" class="muted">No conversation endpoint rows (or VIEW DATABASE STATE restricted).</td></tr>'
        : d.conversationStates.map(s => `<tr><td class="mono">${esc(s.state)}</td><td>${esc(s.stateDescription)}</td><td>${s.count}</td></tr>`).join('');

      document.getElementById('txErrorsBody').innerHTML = (d.transmissionQueueErrors || []).length === 0
        ? '<tr><td colspan="4" class="muted">No sys.transmission_queue errors.</td></tr>'
        : d.transmissionQueueErrors.map(t => `<tr><td class="mono">${esc(t.toServiceName)}</td><td class="mono">${esc(t.messageTypeName)}</td><td class="mono">${esc(t.enqueueTimeUtc)}</td><td>${esc(t.transmissionStatus)}</td></tr>`).join('');

      document.getElementById('subsBody').innerHTML = (d.subscriptions || []).length === 0
        ? '<tr><td colspan="5" class="muted">No durable subscriptions registered.</td></tr>'
        : d.subscriptions.map(s => `<tr>
            <td class="mono">${esc(s.messageType)}</td>
            <td class="mono">${esc(s.endpointName)}</td>
            <td class="mono">${esc(s.subscriberService)}</td>
            <td class="mono">${esc(s.lastSeenAtUtc)}</td>
            <td><button ${d.readOnlyMode ? 'disabled' : ''} onclick="deleteSub('${esc(s.messageType)}','${esc(s.subscriberService)}')" class="danger">Retire</button></td>
          </tr>`).join('');

      renderPipelineSvg(d);
    }

    function renderPipelineSvg(d) {
      const svg = document.getElementById('pipelineSvg');
      const eps = d.endpoints || [];
      const h = Math.max(220, 70 + eps.length * 64);
      svg.setAttribute('viewBox', `0 0 1120 ${h}`);
      let out = `<defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#38bdf8"/></marker></defs>`;
      out += `<rect x="24" y="40" width="210" height="72" rx="10" fill="#1e293b" stroke="#38bdf8" stroke-width="1.5"/>
              <text x="129" y="70" fill="#e2e8f0" font-size="13" font-weight="700" text-anchor="middle">gRPC Broker Service</text>
              <text x="129" y="90" fill="#94a3b8" font-size="11" text-anchor="middle">Streams: ${d.activeGrpcStreams} | Workers: ${d.activeSqlWorkers}</text>`;
      out += `<rect x="24" y="132" width="210" height="58" rx="10" fill="#1e293b" stroke="#f59e0b" stroke-width="1.2"/>
              <text x="129" y="157" fill="#fbbf24" font-size="12" font-weight="600" text-anchor="middle">DialogTimer Retry Queue</text>
              <text x="129" y="176" fill="#94a3b8" font-size="11" text-anchor="middle">[${esc(d.schemaName)}].[q_retry] (${d.retryQueueDepth})</text>`;

      eps.forEach((ep, idx) => {
        const y = 30 + idx * 64;
        const stroke = ep.isReceiveEnabled && !ep.isFlaggedDisabled ? '#22c55e' : '#ef4444';
        out += `<line x1="234" y1="76" x2="340" y2="${y + 24}" stroke="#38bdf8" stroke-width="1.4" marker-end="url(#arr)"/>`;
        out += `<rect x="342" y="${y}" width="310" height="48" rx="8" fill="#1e293b" stroke="${stroke}" stroke-width="1.4"/>
                <text x="356" y="${y + 20}" fill="#e2e8f0" font-size="12" font-weight="700">${esc(ep.endpointName)}</text>
                <text x="356" y="${y + 37}" fill="#94a3b8" font-size="11">${esc(ep.queueName)} | depth: ${ep.queueDepth}</text>`;
        out += `<line x1="652" y1="${y + 24}" x2="740" y2="${y + 24}" stroke="${ep.deadLetterDepth > 0 ? '#f59e0b' : '#475569'}" stroke-width="1.3" marker-end="url(#arr)"/>`;
        out += `<rect x="742" y="${y}" width="175" height="48" rx="8" fill="#1e293b" stroke="${ep.deadLetterDepth > 0 ? '#f59e0b' : '#475569'}" stroke-width="1.2"/>
                <text x="829" y="${y + 20}" fill="#e2e8f0" font-size="11" font-weight="600" text-anchor="middle">DLQ (${ep.deadLetterDepth})</text>
                <text x="829" y="${y + 37}" fill="#94a3b8" font-size="10" text-anchor="middle">${esc(ep.deadLetterQueueName)}</text>`;
        const epClients = (d.connectedClients || []).filter(c => c.endpointName.toLowerCase() === ep.endpointName.toLowerCase()).length;
        out += `<rect x="940" y="${y}" width="155" height="48" rx="8" fill="#1e293b" stroke="#38bdf8" stroke-width="1.2"/>
                <text x="1017" y="${y + 20}" fill="#7dd3fc" font-size="11" font-weight="600" text-anchor="middle">Consumers: ${epClients}</text>
                <text x="1017" y="${y + 37}" fill="#94a3b8" font-size="10" text-anchor="middle">gRPC Stream</text>`;
      });
      svg.innerHTML = out;
    }

    function openDlq(ep) { document.getElementById('dlqEndpointSelect').value = ep; switchTab('dlq'); }
    async function loadDlq() {
      const ep = document.getElementById('dlqEndpointSelect').value;
      if (!ep) { document.getElementById('dlqBody').innerHTML = '<tr><td colspan="7" class="muted">Select an endpoint.</td></tr>'; return; }
      const res = await fetch(`/api/v1/endpoints/${encodeURIComponent(ep)}/dlq?maxCount=50`);
      const d = await res.json();
      document.getElementById('dlqStatus').textContent = `Showing ${d.count} dead-letter entry(ies) for '${d.endpointName}' (payload inspection: ${d.payloadInspectionEnabled ? 'ON' : 'REDACTED'}).`;
      document.getElementById('dlqBody').innerHTML = (d.messages || []).length === 0
        ? '<tr><td colspan="7" class="muted">Dead-letter queue is empty.</td></tr>'
        : d.messages.map(m => `<tr>
            <td class="mono">${esc(m.messageId || '(corrupt)')}</td>
            <td class="mono">${esc(m.messageType || '-')}</td>
            <td><span class="badge badge-warn">${esc(m.reason)}</span></td>
            <td><div class="mono">${esc(m.exceptionType)}</div><div class="muted">${esc(m.faultMessage)}</div></td>
            <td>${m.retryAttempts}/${m.redeliveryAttempts}</td>
            <td class="mono">${esc(m.deadLetteredAtUtc)}</td>
            <td class="mono">${m.payloadRedacted ? '<span class="muted">[REDACTED]</span>' : esc(m.payload ? JSON.stringify(m.payload) : m.rawBodyBase64 || '')}</td>
          </tr>`).join('');
    }
    async function replayDlq() {
      const ep = document.getElementById('dlqEndpointSelect').value;
      if (!ep) return;
      const res = await fetch(`/api/v1/endpoints/${encodeURIComponent(ep)}/dlq/replay`, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ maxCount: 50 }) });
      const d = await res.json();
      document.getElementById('dlqStatus').textContent = res.ok ? `Replayed ${d.replayedCount} message(s), skipped ${d.skippedUnparseableCount} unparseable.` : ('Replay error: ' + (d.error || res.status));
      await refreshAll(); await loadDlq();
    }
    async function purgeDlq() {
      const ep = document.getElementById('dlqEndpointSelect').value;
      if (!ep || !confirm(`Permanently purge DLQ for '${ep}'?`)) return;
      const res = await fetch(`/api/v1/endpoints/${encodeURIComponent(ep)}/dlq`, { method: 'DELETE', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ confirm: true, maxCount: 500 }) });
      const d = await res.json();
      document.getElementById('dlqStatus').textContent = res.ok ? `Purged ${d.purgedCount} DLQ message(s).` : ('Purge error: ' + (d.error || res.status));
      await refreshAll(); await loadDlq();
    }
    async function deleteSub(mt, svc) {
      if (!confirm(`Retire subscription ${mt} -> ${svc}?`)) return;
      await fetch('/api/v1/subscriptions', { method: 'DELETE', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ messageType: mt, subscriberService: svc }) });
      await refreshAll();
    }
    async function loadTopologyScript() {
      const role = document.getElementById('grantRoleInput').value.trim();
      const qs = role ? '?grantRole=' + encodeURIComponent(role) : '';
      const res = await fetch('/api/v1/topology/script' + qs);
      const d = await res.json();
      document.getElementById('scriptOutput').textContent = res.ok ? d.script : ('Error: ' + (d.error || res.status));
    }
    async function validateTopology() {
      const res = await fetch('/api/v1/topology/validate', { method: 'POST' });
      const d = await res.json();
      document.getElementById('validateOutput').textContent = d.isValid
        ? `VALID (DB: ${d.databaseName}, Schema v${d.schemaVersion})`
        : `INVALID — Missing: ${(d.missingObjects || []).join(', ')} | Errors: ${(d.errors || []).join('; ')}`;
    }
    async function runDialogCleanup() {
      const mins = parseInt(document.getElementById('cleanupMinutes').value, 10) || 0;
      const confirmForce = document.getElementById('cleanupConfirm').checked;
      const res = await fetch('/api/v1/admin/cleanup-dialogs', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ confirmForce, olderThanMinutes: mins, maxDialogs: 100 }) });
      const d = await res.json();
      document.getElementById('cleanupOutput').textContent = res.ok ? `Cleaned up ${d.cleanedUpCount} orphaned dialog(s).` : ('Blocked: ' + (d.error || res.status));
      await refreshAll();
    }
    refreshAll();
    setInterval(() => { if (document.getElementById('autoRefresh').checked) refreshAll(); }, 5000);
  </script>
</body>
</html>
""";
}
