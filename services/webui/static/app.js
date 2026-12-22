(() => {
  const sensors = new Map(); // sensor_id -> latest payload
  const anomalies = [];
  const MAX_ANOMALIES = 100;

  const wsStatus = document.getElementById('ws-status');
  const lastUpdate = document.getElementById('last-update');

  function fmtNum(v, digits = 2) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return '—';
    return Number(v).toLocaleString(undefined, { minimumFractionDigits: 0, maximumFractionDigits: digits });
  }
  function fmtInt(v) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return '—';
    return Number(v).toLocaleString();
  }
  function fmtTs(ts) {
    if (!ts) return '—';
    try {
      const d = new Date(ts);
      if (Number.isNaN(d.getTime())) return ts;
      return d.toLocaleTimeString();
    } catch { return ts; }
  }
  function fmtTsFull(ts) {
    if (!ts) return '—';
    try {
      const d = new Date(ts);
      if (Number.isNaN(d.getTime())) return ts;
      return d.toLocaleString();
    } catch { return ts; }
  }
  function esc(s) {
    return String(s ?? '')
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;')
      .replaceAll("'", '&#039;');
  }

  function setWsStatus(ok, text) {
    wsStatus.textContent = text;
    wsStatus.className = 'status-pill ' + (ok ? 'ok' : 'bad');
  }

  function renderSummary(snapshot) {
    const m = snapshot.metrics || {};
    const lag = snapshot.lag || {};
    const a = snapshot.autoscaler || {};
    document.getElementById('m-throughput').textContent = fmtNum(m.throughput_per_sec, 2);
    document.getElementById('m-processed').textContent = fmtInt(m.processed_total);
    document.getElementById('m-anomalies').textContent = fmtInt(m.anomalies_total);
    document.getElementById('m-lag').textContent = (lag.total_lag === null || lag.total_lag === undefined) ? '—' : fmtInt(lag.total_lag);
    const replicas = a.replicas ?? (m.active_processors ?? null);
    document.getElementById('m-replicas').textContent = replicas === null || replicas === undefined ? '—' : fmtInt(replicas);
    const sub = a.decision ? `decision: ${a.decision}` : 'from heartbeats';
    document.getElementById('m-replicas-sub').textContent = sub;
  }

  function renderAutoscaler(a, instances) {
    const decisionEl = document.getElementById('autoscaler-decision');
    const decision = (a && a.decision) || 'unknown';
    decisionEl.textContent = decision;
    decisionEl.className = 'pill ' + (
      decision === 'scale_up' ? 'warn' :
      decision === 'scale_down' ? 'info' :
      decision === 'hold' ? 'ok' :
      decision === 'cooldown' ? 'info' :
      decision === 'error' ? 'bad' : ''
    );

    document.getElementById('a-reason').textContent = (a && a.reason) || '—';
    const replicas = a ? a.replicas : null;
    const minr = a ? a.min_replicas : null;
    const maxr = a ? a.max_replicas : null;
    document.getElementById('a-replicas').textContent = (replicas === null || replicas === undefined)
      ? '—' : `${replicas} (min ${minr ?? '—'} / max ${maxr ?? '—'})`;
    document.getElementById('a-lag').textContent = (a && a.total_lag !== null && a.total_lag !== undefined) ? fmtInt(a.total_lag) : '—';
    document.getElementById('a-thresholds').textContent = a ? `up > ${a.scale_up_lag}, down < ${a.scale_down_lag}` : '—';
    document.getElementById('a-last-action').textContent = (a && a.last_action) || '—';
    document.getElementById('a-last-scale').textContent = a && a.last_scale_at ? fmtTsFull(a.last_scale_at) : '—';

    // instances table
    const tbody = document.getElementById('instances-body');
    const list = Array.isArray(instances) ? instances : [];
    document.getElementById('instance-count').textContent = `${list.length} instance(s)`;
    if (list.length === 0) {
      tbody.innerHTML = '<tr><td colspan="3" class="muted">No active processor instances reported</td></tr>';
      return;
    }
    tbody.innerHTML = list.map(inst => `
      <tr>
        <td class="mono">${esc(inst.id)}</td>
        <td>${fmtInt(inst.processed)}</td>
        <td class="muted">${esc(fmtTsFull(inst.last_heartbeat))}</td>
      </tr>
    `).join('');
  }

  function renderGenerator(gen) {
    const status = document.getElementById('generator-status');
    const note = document.getElementById('generator-note');
    if (!gen || gen.error) {
      status.textContent = 'unavailable';
      status.className = 'pill bad';
      note.textContent = gen && gen.error ? `Error: ${gen.error}` : 'No data';
      return;
    }
    const cfg = gen.config || gen;
    status.textContent = cfg.enabled ? 'running' : 'paused';
    status.className = 'pill ' + (cfg.enabled ? 'ok' : 'warn');
    note.textContent = gen.last_error ? `Last error: ${gen.last_error}` : '';

    // fill form only if not focused (avoid fighting user)
    const active = document.activeElement;
    const setIfIdle = (id, value) => {
      const el = document.getElementById(id);
      if (!el || el === active) return;
      if (el.type === 'checkbox') el.checked = Boolean(value);
      else el.value = value;
    };
    setIfIdle('cfg-sensors', cfg.sensors ?? 12);
    setIfIdle('cfg-interval', cfg.interval_ms ?? 500);
    setIfIdle('cfg-anomaly', cfg.anomaly_rate ?? 0.03);
    setIfIdle('cfg-noise', cfg.noise_scale ?? 1.0);
    setIfIdle('cfg-enabled', cfg.enabled !== false);
    setIfIdle('cfg-drift', cfg.drift_enabled === true);

    document.getElementById('g-sent').textContent = fmtInt(gen.sent_total);
    document.getElementById('g-injected').textContent = fmtInt(gen.anomalies_injected);
    const uptime = gen.uptime_seconds;
    document.getElementById('g-uptime').textContent = uptime == null ? '—' : formatDuration(uptime);
  }

  function formatDuration(seconds) {
    seconds = Math.max(0, Math.floor(Number(seconds) || 0));
    const h = Math.floor(seconds / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    const s = seconds % 60;
    if (h > 0) return `${h}h ${m}m ${s}s`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
  }

  function renderSensors() {
    const tbody = document.getElementById('sensors-body');
    const list = Array.from(sensors.values()).sort((a, b) => (a.sensor_id || '').localeCompare(b.sensor_id || ''));
    document.getElementById('sensor-count').textContent = `${list.length} sensors`;
    if (list.length === 0) {
      tbody.innerHTML = '<tr><td colspan="10" class="muted">Waiting for data…</td></tr>';
      return;
    }
    tbody.innerHTML = list.map(s => {
      const anomaly = s.anomaly || {};
      const stats = s.stats || {};
      const isAnomaly = Boolean(anomaly.is_anomaly);
      const kind = anomaly.kind || '';
      const badgeClass = !isAnomaly ? 'ok' : (kind === 'spike' ? 'spike' : kind === 'drop' ? 'drop' : kind === 'out_of_range' ? 'out_of_range' : 'anomaly');
      const badgeText = !isAnomaly ? 'ok' : (kind || 'anomaly');
      const minmax = (stats.min !== undefined && stats.max !== undefined) ? `${fmtNum(stats.min, 3)} / ${fmtNum(stats.max, 3)}` : '—';
      return `
        <tr class="${isAnomaly ? 'anomaly-row' : ''}">
          <td class="mono">${esc(s.sensor_id)}</td>
          <td>${esc(s.type || '—')}</td>
          <td class="value-cell">${fmtNum(s.value, 3)} <span class="muted">${esc(s.unit || '')}</span></td>
          <td>${fmtNum(stats.mean, 3)}</td>
          <td>${fmtNum(stats.std, 3)}</td>
          <td>${minmax}</td>
          <td>${stats.count ? fmtInt(stats.count) : '—'}</td>
          <td><span class="badge ${badgeClass}" title="${esc(anomaly.reason || '')}">${esc(badgeText)}</span></td>
          <td class="mono muted">${esc((s.processor_id || '').split('-').slice(-1)[0] || s.processor_id || '—')}</td>
          <td class="muted">${esc(fmtTs(s.ts))}</td>
        </tr>
      `;
    }).join('');
  }

  function renderAnomalies() {
    const tbody = document.getElementById('anomalies-body');
    document.getElementById('anomaly-count').textContent = `${anomalies.length} shown`;
    if (anomalies.length === 0) {
      tbody.innerHTML = '<tr><td colspan="8" class="muted">No anomalies yet</td></tr>';
      return;
    }
    tbody.innerHTML = anomalies.slice(0, 100).map(a => {
      const anomaly = a.anomaly || {};
      const kind = anomaly.kind || 'anomaly';
      const badgeClass = kind === 'spike' ? 'spike' : kind === 'drop' ? 'drop' : kind === 'out_of_range' ? 'out_of_range' : 'anomaly';
      return `
        <tr class="anomaly-row">
          <td class="muted">${esc(fmtTs(a.ts))}</td>
          <td class="mono">${esc(a.sensor_id)}</td>
          <td>${esc(a.type || '—')}</td>
          <td class="value-cell">${fmtNum(a.value, 3)} <span class="muted">${esc(a.unit || '')}</span></td>
          <td><span class="badge ${badgeClass}">${esc(kind)}</span></td>
          <td>${fmtNum(anomaly.score, 3)}</td>
          <td class="reason-cell">${esc(anomaly.reason || '')}</td>
          <td class="mono muted">${esc((a.processor_id || '').split('-').slice(-1)[0] || a.processor_id || '—')}</td>
        </tr>
      `;
    }).join('');
  }

  function pushAnomaly(payload) {
    // de-dup by event identity (sensor_id + ts + value)
    const key = `${payload.sensor_id}|${payload.ts}|${payload.value}`;
    if (anomalies.length > 0) {
      const top = anomalies[0];
      const topKey = `${top.sensor_id}|${top.ts}|${top.value}`;
      if (topKey === key) return;
    }
    anomalies.unshift(payload);
    if (anomalies.length > MAX_ANOMALIES) anomalies.length = MAX_ANOMALIES;
  }

  async function loadSnapshot() {
    try {
      const res = await fetch('/api/snapshot');
      const data = await res.json();
      (data.sensors || []).forEach(s => sensors.set(s.sensor_id, s));
      // anomalies come newest-first already
      anomalies.length = 0;
      (data.anomalies || []).forEach(a => anomalies.push(a));
      renderSummary(data);
      renderAutoscaler(data.autoscaler, data.instances);
      renderGenerator(data.generator);
      renderSensors();
      renderAnomalies();
      lastUpdate.textContent = `Last update: ${new Date().toLocaleTimeString()}`;
    } catch (e) {
      console.error('snapshot load failed', e);
    }
  }

  function connectWs() {
    const proto = location.protocol === 'https:' ? 'wss' : 'ws';
    const ws = new WebSocket(`${proto}://${location.host}/ws`);

    ws.onopen = () => setWsStatus(true, 'WS: connected');
    ws.onclose = () => {
      setWsStatus(false, 'WS: disconnected (reconnecting…)');
      setTimeout(connectWs, 2000);
    };
    ws.onerror = () => setWsStatus(false, 'WS: error');

    ws.onmessage = (evt) => {
      let msg;
      try { msg = JSON.parse(evt.data); } catch { return; }
      const { channel, payload } = msg;
      if (channel === 'sensor:updates' && payload && payload.sensor_id) {
        sensors.set(payload.sensor_id, payload);
        // incremental render (cheap enough)
        renderSensors();
        // keep anomalies feed in sync when anomalies come via sensor updates too
        if (payload.anomaly && payload.anomaly.is_anomaly) {
          // avoid double insert if also received on anomalies:stream
          // handled by pushAnomaly de-dup
        }
      } else if (channel === 'anomalies:stream' && payload) {
        pushAnomaly(payload);
        renderAnomalies();
      } else if (channel === 'autoscaler:updates' && payload) {
        renderAutoscaler(payload, null);
        // update replica card
        document.getElementById('m-replicas').textContent = payload.replicas ?? '—';
        document.getElementById('m-replicas-sub').textContent = `decision: ${payload.decision || '—'}`;
        document.getElementById('m-lag').textContent = (payload.total_lag === null || payload.total_lag === undefined) ? '—' : fmtInt(payload.total_lag);
      } else if (channel === 'metrics:summary' && payload) {
        document.getElementById('m-throughput').textContent = fmtNum(payload.throughput_per_sec, 2);
        document.getElementById('m-processed').textContent = fmtInt(payload.processed_total);
        document.getElementById('m-anomalies').textContent = fmtInt(payload.anomalies_total);
        if (payload.autoscaler) {
          renderAutoscaler(payload.autoscaler, null);
          document.getElementById('m-replicas').textContent = payload.autoscaler.replicas ?? '—';
          document.getElementById('m-replicas-sub').textContent = `decision: ${payload.autoscaler.decision || '—'}`;
          document.getElementById('m-lag').textContent = (payload.autoscaler.total_lag === null || payload.autoscaler.total_lag === undefined) ? '—' : fmtInt(payload.autoscaler.total_lag);
        }
        lastUpdate.textContent = `Last update: ${new Date().toLocaleTimeString()}`;
      }
    };
  }

  async function refreshGeneratorConfig() {
    try {
      const res = await fetch('/api/generator/config');
      const cfg = await res.json();
      renderGenerator({ config: cfg });
      document.getElementById('generator-note').textContent = 'Config refreshed.';
    } catch (e) {
      document.getElementById('generator-note').textContent = `Refresh failed: ${e}`;
    }
  }

  async function submitGeneratorConfig(e) {
    e.preventDefault();
    const note = document.getElementById('generator-note');
    const body = {
      sensors: Number(document.getElementById('cfg-sensors').value),
      interval_ms: Number(document.getElementById('cfg-interval').value),
      anomaly_rate: Number(document.getElementById('cfg-anomaly').value),
      noise_scale: Number(document.getElementById('cfg-noise').value),
      enabled: document.getElementById('cfg-enabled').checked,
      drift_enabled: document.getElementById('cfg-drift').checked,
    };
    try {
      note.textContent = 'Applying…';
      const res = await fetch('/api/generator/config', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(typeof data === 'string' ? data : JSON.stringify(data));
      renderGenerator({ config: data });
      note.textContent = `Applied at ${new Date().toLocaleTimeString()}.`;
    } catch (err) {
      note.textContent = `Apply failed: ${err.message || err}`;
    }
  }

  document.getElementById('generator-form').addEventListener('submit', submitGeneratorConfig);
  document.getElementById('btn-refresh-config').addEventListener('click', refreshGeneratorConfig);

  // initial load + websocket
  loadSnapshot();
  connectWs();
  // periodic snapshot refresh (keeps lag/instances accurate)
  setInterval(loadSnapshot, 15000);
})();
