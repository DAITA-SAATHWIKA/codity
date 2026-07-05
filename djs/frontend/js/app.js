/* Distributed Job Scheduler — dashboard application logic. */

const state = {
  user: null,
  projects: [],
  policies: [],
  selectedProjectId: null,
  queuesByProject: {},   // projectId -> [queue,...]
  allQueues: [],         // flattened, refreshed alongside projects
  jobsPage: 1,
  pollTimer: null,
  currentView: 'overview',
};

const PIPELINE_STAGES = [
  { key: 'scheduled', label: 'Scheduled', color: 'var(--violet)' },
  { key: 'queued', label: 'Queued', color: 'var(--amber)' },
  { key: 'claimed', label: 'Claimed', color: 'var(--blue)' },
  { key: 'running', label: 'Running', color: 'var(--cyan)' },
  { key: 'completed', label: 'Completed', color: 'var(--green)' },
  { key: 'dead_letter', label: 'Dead letter', color: 'var(--red)' },
];

// ---------------------------------------------------------------- toast ---

function toast(message, kind = '') {
  const el = document.getElementById('toast');
  el.textContent = message;
  el.className = 'toast' + (kind ? ' ' + kind : '');
  el.classList.remove('hidden');
  clearTimeout(el._t);
  el._t = setTimeout(() => el.classList.add('hidden'), 3500);
}

function fmtDate(iso) {
  if (!iso) return '—';
  const d = new Date(iso + (iso.endsWith('Z') ? '' : 'Z'));
  return d.toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

function fmtRelative(iso) {
  if (!iso) return '—';
  const then = new Date(iso + (iso.endsWith('Z') ? '' : 'Z')).getTime();
  const diffSec = Math.round((Date.now() - then) / 1000);
  if (diffSec < 5) return 'just now';
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.round(diffSec / 60)}m ago`;
  return `${Math.round(diffSec / 3600)}h ago`;
}

function badge(status) {
  return `<span class="badge badge-${status}">${status.replace('_', ' ').toLowerCase()}</span>`;
}

// ------------------------------------------------------------- auth flow --

function initAuth() {
  document.getElementById('api-base-input').value = Api.getBaseUrl();
  document.getElementById('api-base-input').addEventListener('change', (e) => Api.setBaseUrl(e.target.value));

  document.querySelectorAll('.auth-tab').forEach(tab => {
    tab.addEventListener('click', () => {
      document.querySelectorAll('.auth-tab').forEach(t => t.classList.remove('active'));
      tab.classList.add('active');
      const isLogin = tab.dataset.tab === 'login';
      document.getElementById('login-form').classList.toggle('hidden', !isLogin);
      document.getElementById('register-form').classList.toggle('hidden', isLogin);
    });
  });

  document.getElementById('login-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    const errEl = document.getElementById('login-error');
    errEl.textContent = '';
    try {
      const resp = await Api.post('/api/auth/login', { email: fd.get('email'), password: fd.get('password') });
      Api.setToken(resp.access_token);
      await bootApp();
    } catch (err) {
      errEl.textContent = err.message;
    }
  });

  document.getElementById('register-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    const errEl = document.getElementById('register-error');
    errEl.textContent = '';
    try {
      const resp = await Api.post('/api/auth/register', {
        org_name: fd.get('org_name'), email: fd.get('email'), password: fd.get('password'),
      });
      Api.setToken(resp.access_token);
      await bootApp();
    } catch (err) {
      errEl.textContent = err.message;
    }
  });

  document.getElementById('logout-btn').addEventListener('click', () => {
    Api.setToken(null);
    stopPolling();
    document.getElementById('app').classList.add('hidden');
    document.getElementById('auth-screen').classList.remove('hidden');
  });
}

async function bootApp() {
  try {
    state.user = await Api.get('/api/auth/me');
  } catch (e) {
    return; // token invalid/expired; stay on auth screen
  }
  document.getElementById('auth-screen').classList.add('hidden');
  document.getElementById('app').classList.remove('hidden');
  document.getElementById('user-email').textContent = state.user.email;
  document.getElementById('user-role').textContent = state.user.role;
  document.getElementById('user-avatar').textContent = state.user.email[0].toUpperCase();

  await refreshProjectsAndQueues();
  await refreshPolicies();
  switchView('overview');
  startPolling();
}

// ------------------------------------------------------------ navigation --

function initNav() {
  document.querySelectorAll('.nav-item').forEach(btn => {
    btn.addEventListener('click', () => switchView(btn.dataset.view));
  });
}

function switchView(view) {
  state.currentView = view;
  document.querySelectorAll('.nav-item').forEach(b => b.classList.toggle('active', b.dataset.view === view));
  document.querySelectorAll('.view').forEach(v => v.classList.remove('active'));
  document.getElementById('view-' + view).classList.add('active');

  if (view === 'overview') loadOverview();
  if (view === 'queues') { renderProjectList(); renderPolicyList(); }
  if (view === 'jobs') loadJobs();
  if (view === 'workers') loadWorkers();
  if (view === 'dlq') loadDlq();
}

function startPolling() {
  stopPolling();
  state.pollTimer = setInterval(() => {
    if (state.currentView === 'overview') loadOverview();
    if (state.currentView === 'workers') loadWorkers();
    if (state.currentView === 'jobs') loadJobs(true);
  }, 4000);
}
function stopPolling() { if (state.pollTimer) clearInterval(state.pollTimer); }

// ------------------------------------------------------------- overview --

async function loadOverview() {
  let data;
  try { data = await Api.get('/api/metrics/overview'); } catch (e) { return; }

  const counts = data.jobs_by_status || {};
  const pipeline = document.getElementById('pipeline-viz');
  pipeline.innerHTML = PIPELINE_STAGES.map(stage => `
    <div class="pipe-stage" style="--stage-color:${stage.color}">
      <div class="pipe-count">${counts[stage.key.toUpperCase()] || 0}</div>
      <div class="pipe-label">${stage.label}</div>
    </div>
  `).join('');

  document.getElementById('m-throughput').textContent = data.throughput_last_10min ?? 0;
  document.getElementById('m-duration').textContent = data.avg_duration_ms ? `${Math.round(data.avg_duration_ms)}ms` : '—';
  document.getElementById('m-workers').textContent = data.active_workers ?? 0;
  document.getElementById('m-workers-sub').textContent = `of ${data.total_workers ?? 0} total`;
  document.getElementById('m-queues').textContent = data.queue_count ?? 0;
}

// --------------------------------------------------------- projects/queues -

async function refreshProjectsAndQueues() {
  state.projects = await Api.get('/api/projects');
  state.allQueues = [];
  for (const p of state.projects) {
    const queues = await Api.get(`/api/projects/${p.id}/queues`);
    state.queuesByProject[p.id] = queues;
    state.allQueues.push(...queues.map(q => ({ ...q, projectName: p.name })));
  }
  ensureSelectedProject();
  populateJobQueueSelect();
}

async function refreshPolicies() {
  state.policies = await Api.get('/api/retry-policies');
  const sel = document.getElementById('queue-policy-select');
  sel.innerHTML = '<option value="">None</option>' + state.policies.map(p =>
    `<option value="${p.id}">${p.name} (${p.strategy.toLowerCase()})</option>`).join('');
}

function renderProjectList() {
  const el = document.getElementById('project-list');
  ensureSelectedProject();
  if (!state.projects.length) {
    el.innerHTML = '<div class="empty-state">No projects yet. Create one to get started.</div>';
    renderQueueList();
    return;
  }
  el.innerHTML = state.projects.map(p => `
    <div class="list-item ${p.id === state.selectedProjectId ? 'selected' : ''}" data-project-id="${p.id}">
      <div>
        <div class="list-item-title">${escapeHtml(p.name)}</div>
        <div class="list-item-meta">${(state.queuesByProject[p.id] || []).length} queue(s)</div>
      </div>
    </div>
  `).join('');
  el.querySelectorAll('.list-item').forEach(item => {
    item.addEventListener('click', () => selectProject(Number(item.dataset.projectId)));
  });
  if (state.selectedProjectId) renderQueueList();
}

function ensureSelectedProject() {
  const hasSelectedProject = state.projects.some(p => p.id === state.selectedProjectId);
  if (!state.projects.length) {
    state.selectedProjectId = null;
  } else if (!hasSelectedProject) {
    state.selectedProjectId = state.projects[0].id;
  }
  updateQueuePanelState();
}

function updateQueuePanelState() {
  const queueBtn = document.getElementById('new-queue-btn');
  if (queueBtn) queueBtn.disabled = !state.selectedProjectId;

  const title = document.getElementById('queues-panel-title');
  if (!title) return;

  const proj = state.projects.find(p => p.id === state.selectedProjectId);
  title.textContent = proj ? `Queues — ${proj.name}` : 'Queues';
}

function selectProject(id) {
  state.selectedProjectId = id;
  updateQueuePanelState();
  renderProjectList();
}

function renderQueueList() {
  const el = document.getElementById('queue-list');
  if (!state.selectedProjectId) {
    el.innerHTML = '<div class="empty-state">Create or select a project to add queues.</div>';
    return;
  }
  const queues = state.queuesByProject[state.selectedProjectId] || [];
  if (!queues.length) {
    el.innerHTML = '<div class="empty-state">No queues in this project yet.</div>';
    return;
  }
  el.innerHTML = queues.map(q => `
    <div class="list-item" data-queue-id="${q.id}">
      <div>
        <div class="list-item-title">${escapeHtml(q.name)} ${badge(q.status)}</div>
        <div class="list-item-meta">priority ${q.priority} · concurrency ${q.concurrency_limit}</div>
      </div>
      <div class="list-item-actions">
        <button class="btn btn-sm" data-action="toggle-queue" data-id="${q.id}" data-status="${q.status}">
          ${q.status === 'ACTIVE' ? 'Pause' : 'Resume'}
        </button>
        <button class="btn btn-sm" data-action="stats-queue" data-id="${q.id}">Stats</button>
      </div>
    </div>
  `).join('');

  el.querySelectorAll('[data-action="toggle-queue"]').forEach(btn => {
    btn.addEventListener('click', async (e) => {
      e.stopPropagation();
      const id = btn.dataset.id;
      const action = btn.dataset.status === 'ACTIVE' ? 'pause' : 'resume';
      try {
        await Api.post(`/api/queues/${id}/${action}`);
        toast(`Queue ${action}d`, 'success');
        await refreshProjectsAndQueues();
        renderProjectList();
      } catch (err) { toast(err.message, 'error'); }
    });
  });
  el.querySelectorAll('[data-action="stats-queue"]').forEach(btn => {
    btn.addEventListener('click', async (e) => {
      e.stopPropagation();
      try {
        const stats = await Api.get(`/api/queues/${btn.dataset.id}/stats`);
        toast(`Queued ${stats.queued} · Running ${stats.running} · Completed ${stats.completed} · Dead-letter ${stats.dead_letter}`);
      } catch (err) { toast(err.message, 'error'); }
    });
  });
}

function renderPolicyList() {
  const el = document.getElementById('policy-list');
  if (!state.policies.length) {
    el.innerHTML = '<div class="empty-state">No retry policies yet.</div>';
    return;
  }
  el.innerHTML = state.policies.map(p => `
    <div class="list-item">
      <div>
        <div class="list-item-title">${escapeHtml(p.name)}</div>
        <div class="list-item-meta">${p.strategy.toLowerCase()} · base ${p.base_delay_seconds}s · max ${p.max_delay_seconds}s · ${p.max_retries} retries</div>
      </div>
    </div>
  `).join('');
}

function populateJobQueueSelect() {
  const sel = document.getElementById('job-queue-select');
  sel.innerHTML = state.allQueues.map(q => `<option value="${q.id}">${q.projectName} / ${q.name}</option>`).join('');
}

// -------------------------------------------------------------- jobs view -

async function loadJobs(silent) {
  const status = document.getElementById('job-status-filter').value;
  const jobType = document.getElementById('job-type-filter').value;
  const params = new URLSearchParams({ page: state.jobsPage, page_size: 25 });
  if (status) params.set('status', status);
  if (jobType) params.set('job_type', jobType);

  let page;
  try { page = await Api.get('/api/jobs?' + params.toString()); } catch (e) { if (!silent) toast(e.message, 'error'); return; }

  const tbody = document.getElementById('jobs-tbody');
  if (!page.items.length) {
    tbody.innerHTML = `<tr><td colspan="8"><div class="empty-state">No jobs match these filters.</div></td></tr>`;
  } else {
    tbody.innerHTML = page.items.map(j => `
      <tr data-job-id="${j.id}">
        <td class="mono">#${j.id}</td>
        <td>${escapeHtml(j.handler)}</td>
        <td class="mono">${j.job_type}</td>
        <td>${badge(j.status)}</td>
        <td class="mono">${j.attempt}/${j.max_retries}</td>
        <td class="mono">${j.queue_id}</td>
        <td class="mono">${fmtRelative(j.created_at)}</td>
        <td></td>
      </tr>
    `).join('');
    tbody.querySelectorAll('tr').forEach(row => {
      row.addEventListener('click', () => openJobDetail(Number(row.dataset.jobId)));
    });
  }

  document.getElementById('jobs-pager').innerHTML = `
    <button class="btn btn-sm" id="prev-page" ${page.page <= 1 ? 'disabled' : ''}>← Prev</button>
    <span class="mono" style="align-self:center;color:var(--text-faint)">Page ${page.page} of ${Math.max(page.total_pages, 1)} (${page.total} total)</span>
    <button class="btn btn-sm" id="next-page" ${page.page >= page.total_pages ? 'disabled' : ''}>Next →</button>
  `;
  document.getElementById('prev-page').addEventListener('click', () => { state.jobsPage--; loadJobs(); });
  document.getElementById('next-page').addEventListener('click', () => { state.jobsPage++; loadJobs(); });
}

async function openJobDetail(jobId) {
  let job, executions, logs;
  try {
    [job, executions, logs] = await Promise.all([
      Api.get(`/api/jobs/${jobId}`),
      Api.get(`/api/jobs/${jobId}/executions`),
      Api.get(`/api/jobs/${jobId}/logs`),
    ]);
  } catch (e) { toast(e.message, 'error'); return; }

  document.getElementById('detail-title').textContent = `Job #${job.id} — ${job.handler}`;
  const canCancel = ['QUEUED', 'SCHEDULED', 'RETRYING'].includes(job.status);
  const canRetry = ['FAILED', 'DEAD_LETTER'].includes(job.status);

  document.getElementById('detail-body').innerHTML = `
    <div class="detail-section">
      <div class="detail-kv">
        <div>Status</div><div>${badge(job.status)}</div>
        <div>Type</div><div class="mono">${job.job_type}</div>
        <div>Attempt</div><div class="mono">${job.attempt} / ${job.max_retries}</div>
        <div>Queue</div><div class="mono">#${job.queue_id}</div>
        <div>UUID</div><div class="mono">${job.uuid}</div>
        <div>Created</div><div class="mono">${fmtDate(job.created_at)}</div>
        <div>Run at</div><div class="mono">${fmtDate(job.run_at)}</div>
      </div>
    </div>
    <div class="detail-section">
      <h4>Payload</h4>
      <pre class="payload-block">${escapeHtml(job.payload ? JSON.stringify(JSON.parse(job.payload), null, 2) : '(none)')}</pre>
    </div>
    <div class="detail-section">
      <h4>Executions (${executions.length})</h4>
      ${executions.length ? executions.map(ex => `
        <div class="detail-kv" style="margin-bottom:10px;">
          <div>Attempt ${ex.attempt_number}</div><div>${badge(ex.status)} <span class="mono">${ex.duration_ms ? ex.duration_ms + 'ms' : ''}</span></div>
          ${ex.error ? `<div>Error</div><div class="mono" style="color:var(--red)">${escapeHtml(ex.error)}</div>` : ''}
        </div>
      `).join('') : '<div class="empty-state">No executions yet.</div>'}
    </div>
    <div class="detail-section">
      <h4>Logs</h4>
      ${logs.length ? logs.map(l => `
        <div class="log-line"><span class="log-level log-level-${l.level}">${l.level}</span><span>${escapeHtml(l.message)}</span></div>
      `).join('') : '<div class="empty-state">No logs yet.</div>'}
    </div>
    <div class="modal-actions">
      ${canCancel ? `<button class="btn btn-danger" id="detail-cancel">Cancel job</button>` : ''}
      ${canRetry ? `<button class="btn btn-primary" id="detail-retry">Re-queue job</button>` : ''}
    </div>
  `;

  const cancelBtn = document.getElementById('detail-cancel');
  if (cancelBtn) cancelBtn.addEventListener('click', async () => {
    try { await Api.post(`/api/jobs/${jobId}/cancel`); toast('Job cancelled', 'success'); closeModals(); loadJobs(); }
    catch (e) { toast(e.message, 'error'); }
  });
  const retryBtn = document.getElementById('detail-retry');
  if (retryBtn) retryBtn.addEventListener('click', async () => {
    try { await Api.post(`/api/jobs/${jobId}/retry`); toast('Job re-queued', 'success'); closeModals(); loadJobs(); }
    catch (e) { toast(e.message, 'error'); }
  });

  openModal('modal-job-detail');
}

// ----------------------------------------------------------- workers view -

async function loadWorkers() {
  let workers;
  try { workers = await Api.get('/api/workers'); } catch (e) { return; }
  const tbody = document.getElementById('workers-tbody');
  if (!workers.length) {
    tbody.innerHTML = `<tr><td colspan="5"><div class="empty-state">No workers have registered yet. Start one with: python -m app.worker.runner --name worker-1</div></td></tr>`;
    return;
  }
  tbody.innerHTML = workers.map(w => `
    <tr>
      <td>${badge(w.status)}</td>
      <td>${escapeHtml(w.name)}</td>
      <td class="mono">${w.current_load} / ${w.max_concurrency}</td>
      <td class="mono">${fmtDate(w.started_at)}</td>
      <td class="mono">${fmtRelative(w.last_seen_at)}</td>
    </tr>
  `).join('');
}

// --------------------------------------------------------------- dlq view -

async function loadDlq() {
  let page;
  try { page = await Api.get('/api/dlq'); } catch (e) { return; }
  const tbody = document.getElementById('dlq-tbody');
  if (!page.items.length) {
    tbody.innerHTML = `<tr><td colspan="5"><div class="empty-state">Nothing in the dead letter queue.</div></td></tr>`;
    return;
  }
  tbody.innerHTML = page.items.map(d => `
    <tr>
      <td class="mono">#${d.job_id}</td>
      <td class="mono" style="max-width:260px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(d.reason)}</td>
      <td class="mono">${d.attempt_count}</td>
      <td class="mono">${fmtRelative(d.failed_at)}</td>
      <td>${d.resolved ? '<span class="badge badge-COMPLETED">resolved</span>' : '<span class="badge badge-DEAD_LETTER">open</span>'}</td>
      <td>${!d.resolved ? `<button class="btn btn-sm btn-primary" data-retry-job="${d.job_id}">Re-queue</button>` : ''}</td>
    </tr>
  `).join('');
  tbody.querySelectorAll('[data-retry-job]').forEach(btn => {
    btn.addEventListener('click', async () => {
      try { await Api.post(`/api/jobs/${btn.dataset.retryJob}/retry`); toast('Job re-queued', 'success'); loadDlq(); }
      catch (e) { toast(e.message, 'error'); }
    });
  });
}

// ------------------------------------------------------------------ modals

function openModal(id) {
  document.getElementById('modal-backdrop').classList.remove('hidden');
  document.querySelectorAll('.modal').forEach(m => m.classList.remove('open'));
  document.getElementById(id).classList.add('open');
}
function closeModals() {
  document.getElementById('modal-backdrop').classList.add('hidden');
  document.querySelectorAll('.modal').forEach(m => m.classList.remove('open'));
}

function initModals() {
  document.getElementById('modal-backdrop').addEventListener('click', (e) => {
    if (e.target.id === 'modal-backdrop') closeModals();
  });
  document.querySelectorAll('[data-close-modal]').forEach(btn => btn.addEventListener('click', closeModals));

  document.getElementById('new-project-btn').addEventListener('click', () => openModal('modal-project'));
  document.getElementById('new-queue-btn').addEventListener('click', () => openModal('modal-queue'));
  document.getElementById('new-policy-btn').addEventListener('click', () => openModal('modal-policy'));
  document.getElementById('new-job-btn').addEventListener('click', () => {
    if (!state.allQueues.length) { toast('Create a queue first', 'error'); return; }
    document.getElementById('job-form-error').textContent = '';
    updateJobFormFields();
    openModal('modal-job');
  });

  document.getElementById('project-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    try {
      const project = await Api.post('/api/projects', { name: fd.get('name'), description: fd.get('description') || null });
      state.selectedProjectId = project.id;
      toast('Project created', 'success');
      closeModals(); e.target.reset();
      await refreshProjectsAndQueues();
      renderProjectList();
    } catch (err) { toast(err.message, 'error'); }
  });

  document.getElementById('queue-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    if (!state.selectedProjectId) { toast('Select a project first', 'error'); return; }
    const fd = new FormData(e.target);
    try {
      await Api.post(`/api/projects/${state.selectedProjectId}/queues`, {
        name: fd.get('name'),
        priority: Number(fd.get('priority')),
        concurrency_limit: Number(fd.get('concurrency_limit')),
        default_retry_policy_id: fd.get('default_retry_policy_id') ? Number(fd.get('default_retry_policy_id')) : null,
      });
      toast('Queue created', 'success');
      closeModals(); e.target.reset();
      await refreshProjectsAndQueues();
      renderProjectList();
    } catch (err) { toast(err.message, 'error'); }
  });

  document.getElementById('policy-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    try {
      await Api.post('/api/retry-policies', {
        name: fd.get('name'),
        strategy: fd.get('strategy'),
        base_delay_seconds: Number(fd.get('base_delay_seconds')),
        max_delay_seconds: Number(fd.get('max_delay_seconds')),
        max_retries: Number(fd.get('max_retries')),
      });
      toast('Retry policy created', 'success');
      closeModals(); e.target.reset();
      await refreshPolicies();
      renderPolicyList();
    } catch (err) { toast(err.message, 'error'); }
  });

  document.getElementById('job-type-select').addEventListener('change', updateJobFormFields);

  document.getElementById('job-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target);
    const errEl = document.getElementById('job-form-error');
    errEl.textContent = '';

    let payload = null;
    if (fd.get('payload') && fd.get('payload').trim()) {
      try { payload = JSON.parse(fd.get('payload')); }
      catch { errEl.textContent = 'Payload must be valid JSON'; return; }
    }

    const body = {
      job_type: fd.get('job_type'),
      handler: fd.get('handler'),
      payload,
      priority: Number(fd.get('priority')) || 0,
      idempotency_key: fd.get('idempotency_key') || null,
      max_retries: fd.get('max_retries') ? Number(fd.get('max_retries')) : null,
    };

    if (body.job_type === 'DELAYED') body.delay_seconds = Number(fd.get('delay_seconds'));
    if (body.job_type === 'SCHEDULED') {
      if (!fd.get('run_at')) { errEl.textContent = 'Pick a run-at time'; return; }
      body.run_at = new Date(fd.get('run_at')).toISOString();
    }
    if (body.job_type === 'RECURRING') {
      body.cron_expression = fd.get('cron_expression');
      body.name = fd.get('name');
    }
    if (body.job_type === 'BATCH') {
      const lines = (fd.get('items') || '').split('\n').map(l => l.trim()).filter(Boolean);
      try { body.items = lines.map(l => JSON.parse(l)); }
      catch { errEl.textContent = 'Each batch line must be valid JSON'; return; }
      if (!body.items.length) { errEl.textContent = 'Add at least one batch item'; return; }
    }

    const queueId = fd.get('queue_id');
    try {
      await Api.post(`/api/queues/${queueId}/jobs`, body);
      toast('Job submitted', 'success');
      closeModals(); e.target.reset();
      if (state.currentView === 'jobs') loadJobs();
    } catch (err) { errEl.textContent = err.message; }
  });
}

function updateJobFormFields() {
  const type = document.getElementById('job-type-select').value;
  document.getElementById('field-delay').classList.toggle('hidden', type !== 'DELAYED');
  document.getElementById('field-runat').classList.toggle('hidden', type !== 'SCHEDULED');
  document.getElementById('field-cron').classList.toggle('hidden', type !== 'RECURRING');
  document.getElementById('field-name').classList.toggle('hidden', type !== 'RECURRING');
  document.getElementById('field-items').classList.toggle('hidden', type !== 'BATCH');
}

// ------------------------------------------------------------- misc utils -

function escapeHtml(str) {
  if (str === null || str === undefined) return '';
  return String(str).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

// ------------------------------------------------------------------ init --

document.addEventListener('DOMContentLoaded', async () => {
  initAuth();
  initNav();
  initModals();
  document.getElementById('job-status-filter').addEventListener('change', () => { state.jobsPage = 1; loadJobs(); });
  document.getElementById('job-type-filter').addEventListener('change', () => { state.jobsPage = 1; loadJobs(); });

  if (Api.getToken()) {
    await bootApp();
  }
});
