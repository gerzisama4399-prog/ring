'use strict';

const $ = (id) => document.getElementById(id);
const main = $('main');
const uploadDialog = $('upload-dialog');
const editDialog = $('edit-dialog');
const deleteDialog = $('delete-dialog');
const dispatchDialog = $('dispatch-dialog');
const resumeDialog = $('resume-dialog');
const views = {recordings: '录音摘要', shared: 'MCP 共享总览', ledger: 'AI 使用总账', zone: '隔离与回收站'};
const stages = {
  queued: '排队中', transcribing: '本地转写', routing: '隐私检查与分流',
  archiving: '保存与归档', complete: '已完成', failed: '待重试',
};
const aiChoices = ['Gemini', '豆包', 'ChatGPT', 'Grok', '其他'];
const dispatchLabels = {
  '待派发': ['待派发', 'dispatch-pending'], '执行中': ['🟡 AI 执行中', 'dispatch-running'],
  '已完成': ['🟢 已完成', 'used'], '失败': ['🔴 派发失败', 'dispatch-failed'],
  '无需派发': ['无需派发', 'dispatch-pending'],
};
const dispatchBusy = new Set();
const handoffBusy = new Set();
const stopBusy = new Set();
const personaBusy = new Set();
const igniteBusy = new Set();
const reanalyzeBusy = new Set();
const thoughtDrafts = new Map();
const highlightedSlices = new Map();
const details = new Map();
const detailLoading = new Set();
const expanded = new Set();
const folds = new Map();
const zoneCache = new Map();
const zoneExpanded = new Map();
let selectedZone = '隐私隔离';
let view = 'recordings';
let targetId;
let targetSliceId;
let pendingJump = false;
let data;
let sharedSlices = new Map();
let lastSnapshot = '';
let jobs = [];
let jobsSignature = '';
let ledgerStatus = 'all';
let ledgerAi = 'all';
let ledgerChannel = 'all';
let editing;
let deleting;
let uploadBusy = false;
let toastTimer;
let snapshotRequest = 0;
let pollTimer;
let quickPollUntil = 0;
let perspectiveRequest = 0;
let composingThought = false;

function element(tag, className = '', ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  for (const child of children.flat(Infinity)) {
    if (child != null) node.append(child);
  }
  return node;
}

function button(text, action, className = 'button secondary') {
  const node = element('button', className, text);
  node.type = 'button';
  node.addEventListener('click', action);
  return node;
}

function hint(text) {
  const node = element('span', 'chevron', text);
  node.setAttribute('aria-hidden', 'true');
  return node;
}

function pill(text, kind = '') {
  return element('span', 'pill ' + kind, text);
}

function toast(text) {
  $('toast').textContent = text;
  $('toast').hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { $('toast').hidden = true; }, 3600);
}

async function api(path, options = {}) {
  const headers = {...options.headers};
  if (options.method && options.method !== 'GET') headers['X-Ring-Console'] = '1';
  if (options.body && typeof options.body === 'string') headers['Content-Type'] = 'application/json';
  const response = await fetch('/api' + path, {...options, headers});
  const result = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(typeof result.detail === 'string' ? result.detail : '操作未完成，请稍后重试。');
  return result;
}

function timeStamp(value) {
  if (!value) return '时间未知';
  return value.replace('T', ' ').slice(0, 16);
}

function timecode(value) {
  if (!value) return '—';
  return value.startsWith('00:') && value.split(':').length === 3 ? value.slice(3) : value;
}

function runtime(seconds) {
  if (!Number.isFinite(seconds)) return '时长未知';
  const whole = Math.round(seconds);
  const mins = Math.floor(whole / 60);
  return (mins ? mins + ' 分 ' : '') + whole % 60 + ' 秒';
}

function span(row) {
  return timecode(row.start_time) + '–' + timecode(row.end_time);
}

function source(row) {
  return button(row.recording_filename + ' · ' + span(row),
    () => navigate('recordings', row.recording_id, row.slice_id || row.id), 'source');
}

function head(title, subtitle, actions) {
  return element('header', 'page-head',
    element('div', '', element('h1', '', title), subtitle ? element('p', 'muted', subtitle) : null),
    actions);
}

function empty(text) {
  return element('div', 'empty', text);
}

function isInteracting() {
  return composingThought || Boolean(document.querySelector('.copy-menu[open]'));
}

function runningDispatches() {
  return new Set(data?.recordings.flatMap(row => row.dispatches || [])
    .filter(task => task.status === '执行中' || (task.thread_kind === 'brainstorm' && !task.awaiting_selection && task.status === '待派发'))
    .map(task => task.id) || []).size;
}

function paintDispatchSettings() {
  const config = data?.dispatch_config;
  const label = $('dispatch-toggle-label');
  $('dispatch-open').disabled = !config;
  label.hidden = !config;
  if (!config) return;
  label.classList.toggle('used', config.auto_dispatch);
  label.textContent = config.auto_dispatch ? '自动分发已开启' : '自动分发已关闭';
}

async function refresh(force = false) {
  clearTimeout(pollTimer);
  const request = ++snapshotRequest;
  try {
    const result = await api('/state');
    if (request !== snapshotRequest) return;
    const signature = JSON.stringify(result);
    const changed = lastSnapshot !== signature;
    const previousShares = sharedSlices;
    data = result;
    sharedSlices = new Map(data.shared.map(row => [row.slice_id, row]));
    if (view === 'recordings' && changed) {
      const touched = new Set();
      for (const [id, row] of previousShares) if (!sharedSlices.has(id)) touched.add(row.recording_id);
      for (const [id, row] of sharedSlices) if (!previousShares.has(id)) touched.add(row.recording_id);
      for (const id of touched) if (expanded.has(id) && details.has(id)) loadDetail(id, true);
    }
    $('watcher-label').textContent = data.watcher_running ? '录音监听中' : '监听正在准备';
    document.querySelector('.local-status').classList.toggle('running', data.watcher_running);
    paintDispatchSettings();
    if (force || (changed && !isInteracting())) {
      lastSnapshot = signature;
      render();
    }
  } catch (error) {
    if (request === snapshotRequest && !data) {
      main.replaceChildren(head(views[view], ''), empty('暂时读不到本机数据库。'),
        button('重新读取', () => refresh(true)));
      main.setAttribute('aria-busy', 'false');
    }
    if (request === snapshotRequest && force && data) toast(error.message);
  } finally {
    if (request === snapshotRequest) {
      const quick = runningDispatches() > 0 || Date.now() < quickPollUntil;
      pollTimer = setTimeout(refresh, quick ? 2000 : 6000);
    }
  }
}

function navigate(next, recordingId = '', sliceId = '') {
  const hash = '#' + [next, recordingId, sliceId].filter(Boolean).map(encodeURIComponent).join('/');
  if (location.hash === hash) {
    applyRoute();
  } else {
    location.hash = hash;
  }
}

function applyRoute() {
  const [route, encoded, encodedSlice] = location.hash.slice(1).split('/');
  view = Object.hasOwn(views, route) ? route : 'recordings';
  targetId = undefined;
  targetSliceId = undefined;
  pendingJump = false;
  if (view === 'recordings' && encoded) {
    try {
      targetId = decodeURIComponent(encoded);
      if (encodedSlice) targetSliceId = decodeURIComponent(encodedSlice);
    } catch { targetSliceId = undefined; }
    if (targetId) {
      expanded.add(targetId);
      if (targetSliceId) {
        folds.set('slices/' + targetId, true);
        folds.set('full/' + targetSliceId, true);
        highlightedSlices.set(targetId, new Set([targetSliceId]));
      }
      pendingJump = true;
      loadDetail(targetId);
    }
  }
  if (view === 'zone') loadZone(selectedZone);
  if (!targetId) window.scrollTo(0, 0);
  render();
}

function updateNavigation() {
  $('current-view').textContent = views[view];
  document.querySelectorAll('[data-view]').forEach(node => {
    if (node.dataset.view === view) node.setAttribute('aria-current', 'page');
    else node.removeAttribute('aria-current');
  });
}

function render() {
  updateNavigation();
  if (!data) return;
  main.setAttribute('aria-busy', 'false');
  const focus = main.contains(document.activeElement) ? document.activeElement.dataset.focusKey : null;
  const selection = focus && typeof document.activeElement.selectionStart === 'number' ?
    [document.activeElement.selectionStart, document.activeElement.selectionEnd] : null;
  const body = view === 'recordings' ? renderRecordings()
    : view === 'shared' ? renderShared() : view === 'ledger' ? renderLedger() : renderZone();
  main.replaceChildren(...body);
  restoreFocus(main, focus, selection);
  jumpToTarget();
}

function restoreFocus(container, key, selection) {
  if (!key) return;
  const node = [...container.querySelectorAll('[data-focus-key]')].find(node => node.dataset.focusKey === key);
  node?.focus({preventScroll: true});
  if (node?.setSelectionRange && selection) node.setSelectionRange(...selection);
}

function jumpToTarget() {
  if (!pendingJump || !targetId) return;
  requestAnimationFrame(() => {
    if (!pendingJump || !targetId || (targetSliceId && !details.has(targetId))) return;
    const record = $('record-' + targetId);
    if (!record) return;
    const slice = targetSliceId ? $('slice-' + targetSliceId) : null;
    const target = slice || record;
    pendingJump = false;
    target.scrollIntoView({block: 'start'});
    target.querySelector(slice ? '.slice-title' : '.record-head')?.focus({preventScroll: true});
  });
}

function metric(label, value) {
  return element('div', 'metric', element('span', 'metric-label', label), element('strong', '', String(value)));
}

function personaBar() {
  const focus = element('div', 'focus-bar', element('span', 'focus-caption', '当前重心'));
  for (const item of data.active_focus_tasks || []) {
    const remove = button('×', () => mutatePersona('focus/' + item.task_index,
      '/persona/focus/' + item.task_index, 'DELETE', '已移除这条核心重心。'), 'focus-remove');
    remove.setAttribute('aria-label', '移除核心重心：' + item.label);
    remove.disabled = personaBusy.has('focus/' + item.task_index);
    focus.append(element('span', 'focus-chip', element('span', '', item.label), remove));
  }
  if (!data.active_focus_tasks?.length) focus.append(element('span', 'focus-empty', '设定你正在推进的方向'));
  const add = button('＋', () => $('dispatch-open').click(), 'focus-add');
  add.setAttribute('aria-label', '编辑我的身份与核心重心');
  add.disabled = !data.dispatch_config;
  focus.append(add);
  const section = element('section', 'persona-bar', focus);
  section.setAttribute('aria-label', '动态画像重心');
  for (const proposal of data.persona_proposals || []) {
    const controls = element('div', 'proposal-actions');
    for (const [action, label, message] of [
      ['accept', '＋纳入', '已纳入核心重心，总助手将据此判断新议题。'],
      ['dismiss', '× 只是临时杂事', '已忽略，此话题不再重复提案。'],
    ]) {
      const control = button(label, () => mutatePersona('proposal/' + proposal.id,
        '/persona/proposals/' + proposal.id + '/' + action, 'POST', message),
      action === 'accept' ? 'proposal-accept' : 'source proposal-dismiss');
      control.disabled = personaBusy.has('proposal/' + proposal.id);
      controls.append(control);
    }
    const tag = proposal.topic_tag.startsWith('#') ? proposal.topic_tag : '#' + proposal.topic_tag;
    const text = element('p', 'proposal-copy', '✨ 检测到新焦点 ', element('strong', '', tag),
      '：' + proposal.focus_line + ' —— 要纳入你的核心重心吗？');
    text.title = proposal.reason;
    const row = element('div', 'focus-proposal', text, controls);
    row.dataset.proposalId = proposal.id;
    section.append(row);
  }
  return section;
}

async function mutatePersona(key, path, method, message) {
  if (personaBusy.has(key)) return;
  personaBusy.add(key);
  render();
  try {
    const result = await api(path, {method});
    for (const name of ['active_focus_tasks', 'active_focus_tags', 'persona_proposals', 'persona_digest']) {
      if (Object.hasOwn(result, name)) data[name] = result[name];
    }
    render();
    toast(message);
  } catch (error) {
    toast(error.message);
  } finally {
    personaBusy.delete(key);
    await refresh(true);
  }
}

function renderRecordings() {
  const list = element('div', 'records');
  for (const row of data.recordings) list.append(recordCard(row));
  const metrics = element('div', 'metrics', metric('录音总数', data.recordings.length),
    metric('共享切片', data.shared.length), metric('总账记录', data.ledger.length), metric('AI 执行中', runningDispatches()));
  const jobStrip = element('div', '', '');
  jobStrip.id = 'page-jobs';
  renderJobs(jobStrip);
  const heading = element('div', 'section-heading', element('h2', '', '最近录音'), element('span', 'muted', '按处理时间倒序'));
  return [head('录音摘要', '核心议题、完整原话与 AI 对话入口。'), personaBar(), metrics, jobStrip, heading,
    data.recordings.length ? list : empty('暂无录音。你可以从右上角上传一段。')];
}

function recordCard(row) {
  const open = expanded.has(row.id);
  const wave = element('span', 'wave', Array.from({length: 5}, () => element('i')));
  const icon = element('span', 'record-icon', wave);
  icon.setAttribute('aria-hidden', 'true');
  const text = element('span', '',
    element('span', 'record-title', row.filename),
    element('span', 'record-meta', timeStamp(row.recorded_at) + ' · ' + runtime(row.duration_sec)),
    element('span', 'record-summary', row.summary || '暂无摘要'));
  const toggle = button('', () => {
    if (expanded.has(row.id)) expanded.delete(row.id);
    else {
      expanded.add(row.id);
      loadDetail(row.id);
    }
    renderRecord(row.id);
  }, 'record-head');
  toggle.setAttribute('aria-expanded', String(open));
  toggle.setAttribute('aria-controls', 'detail-' + row.id);
  toggle.dataset.focusKey = 'record-' + row.id;
  toggle.append(icon, text, pill(row.valid_count + ' 个有效切片', 'slice-count'), hint());
  const remove = button('删除', () => {
    deleting = row.id;
    $('delete-filename').textContent = row.filename + ' · ' + timeStamp(row.recorded_at);
    $('delete-error').hidden = true;
    deleteDialog.showModal();
  }, 'delete-record');
  remove.setAttribute('aria-label', '删除录音 ' + row.filename + ' · ' + timeStamp(row.recorded_at));
  const card = element('article', 'record' + (targetId === row.id ? ' target' : ''),
    element('div', 'record-top', toggle, remove));
  card.id = 'record-' + row.id;
  if (open) card.append(recordBody(row.id));
  return card;
}

function renderRecord(id) {
  const before = document.getElementById('record-' + id);
  const row = data?.recordings.find(item => item.id === id);
  if (before && row) {
    const focus = before.contains(document.activeElement) ? document.activeElement.dataset.focusKey : null;
    const selection = focus && typeof document.activeElement.selectionStart === 'number' ?
      [document.activeElement.selectionStart, document.activeElement.selectionEnd] : null;
    const next = recordCard(row);
    before.replaceWith(next);
    restoreFocus(next, focus, selection);
    jumpToTarget();
  }
}

async function loadDetail(id, force = false) {
  if ((!force && details.has(id)) || detailLoading.has(id)) return;
  detailLoading.add(id);
  try {
    details.set(id, await api('/recordings/' + encodeURIComponent(id)));
  } catch (error) {
    details.set(id, {error: error.message});
  } finally {
    detailLoading.delete(id);
    if (view === 'recordings') renderRecord(id);
  }
}

function importanceInfo(row) {
  const labels = {高: '🔴 高', 中: '🟣 中', 低: '⚪ 低'};
  const badge = pill(labels[row.importance] || row.importance || '未定级',
    row.importance === '高' ? 'high' : row.importance === '中' ? 'medium' : '');
  if (row.importance_reason) badge.title = row.importance_reason;
  return element('div', 'importance-info', badge,
    row.importance_reason ? element('span', 'importance-reason', row.importance_reason) : null);
}

function recordingTasks(id, detail) {
  const snapshot = data.recordings.find(row => row.id === id);
  const latest = new Set([...sharedSlices.values()].map(row => row.dispatch?.id));
  return (snapshot?.dispatches || detail.dispatches || [])
    .filter(task => latest.has(task.id) && task.status !== '无需派发' && typeof task.task_title === 'string')
    .filter((task, _, tasks) => !tasks.some(row => row.arc_origin || row.arc_insight) || task.arc_origin || task.arc_insight)
    .sort((a, b) => b.id - a.id).slice(0, 4);
}

function compactSection(title, key, content, className) {
  const section = element('details', 'compact-section ' + className,
    element('summary', '', title, hint()), element('div', 'compact-content', content));
  section.open = folds.get(key) || false;
  section.firstElementChild.dataset.focusKey = key;
  section.addEventListener('toggle', () => {
    if (section.isConnected) folds.set(key, section.open);
  });
  return section;
}

function showTaskSources(id, ids) {
  folds.set('slices/' + id, true);
  for (const sliceId of ids) folds.set('full/' + sliceId, true);
  highlightedSlices.set(id, new Set(ids));
  targetId = id;
  targetSliceId = ids[0];
  pendingJump = true;
  renderRecord(id);
}

function taskCard(id, task, slices) {
  const anchor = sharedSlices.get(task.slice_id) || slices.find(row => row.id === task.slice_id) || {};
  const brainstorm = task.thread_kind === 'brainstorm';
  const badge = pill(brainstorm ? '🧭 启示碰撞' : '⚡ 任务执行', brainstorm ? 'kind-brainstorm' : 'kind-execution');
  const labels = element('div', 'task-labels row-actions', badge, importanceInfo(anchor));
  if (task.use_web_search) labels.append(pill('联网检索'));
  const arc = element('dl', 'arc-lines');
  for (const [label, value, key] of [
    ['起因 / 痛点', task.arc_origin, 'origin'], ['转折 / 拉扯', task.arc_shift, 'shift'],
    ['核心启示 / 结论', task.arc_insight, 'insight'],
  ]) {
    if (value) arc.append(element('div', 'arc-row arc-' + key, element('dt', '', label),
      element('dd', '', key === 'insight' ? element('strong', '', value) : value)));
  }
  const evidence = element('div', 'evidence-chain');
  for (const sliceId of task.slice_ids) {
    const chapter = task.slices?.find(row => row.slice_id === sliceId) || slices.find(row => row.id === sliceId);
    if (!chapter) continue;
    const key = 'evidence/' + task.id + '/' + sliceId;
    const title = element('summary', 'evidence-capsule', '📄 ' + span(chapter) + ' 原话：' + chapter.title, hint());
    title.dataset.focusKey = key;
    const source = element('details', 'evidence-item', title,
      element('div', 'transcript evidence-copy', chapter.content || '该原话暂不可读取，请刷新后重试。'));
    source.open = folds.get(key) || false;
    source.addEventListener('toggle', () => { if (source.isConnected) folds.set(key, source.open); });
    evidence.append(source);
  }
  const card = element('article', 'task-card arc-card ' + (brainstorm ? 'brainstorm-card' : 'execution-card'),
    labels, element('h3', '', task.task_title || anchor.title || '核心议题'), arc,
    element('section', 'task-evidence', evidence,
      element('p', 'evidence-note', '送交 AI 时将完整附带以上全部原话语境，无删减断章。')),
    dispatchPanel(task.slice_id, task, Boolean(sharedSlices.get(task.slice_id)), {core: true}));
  card.id = 'task-' + task.id;
  card.dataset.dispatchId = task.id;
  return card;
}

function recordBody(id) {
  const item = details.get(id);
  const body = element('div', 'record-body');
  body.id = 'detail-' + id;
  if (!item) {
    body.append(element('p', 'muted', '正在加载本场议题…'));
    return body;
  }
  if (item.error) {
    body.append(element('p', 'muted', item.error), button('重试读取', () => loadDetail(id, true)));
    return body;
  }
  const tasks = recordingTasks(id, item);
  const reanalyze = button(reanalyzeBusy.has(id) ? '正在按最新画像提炼…' : '🔄 重新提炼脉络',
    () => reanalyzeRecording(id), 'source reanalyze-button');
  reanalyze.dataset.focusKey = 'reanalyze/' + id;
  reanalyze.disabled = reanalyzeBusy.has(id) || (data.recordings.find(row => row.id === id)?.dispatches || [])
    .some(task => task.status === '执行中');
  reanalyze.title = reanalyze.disabled && !reanalyzeBusy.has(id) ? '本场仍有任务执行中，请结束后重新提炼' : '按最新画像重新提炼，保留已有会话和总账';
  const heading = element('div', 'task-section-heading', element('h3', 'task-section-title', '本场核心议题'), reanalyze);
  const section = element('section', 'record-tasks', heading, ...tasks.map(task => taskCard(id, task, item.slices)));
  if (!tasks.length) section.append(element('p', 'core-empty', '本场暂未提炼出核心议题。可按最新重心重新提炼，或在章节明细中手动派发。'));
  body.append(section);
  const slices = element('div', 'slice-lines');
  for (const storedRow of item.slices) {
    const sharedRow = sharedSlices.get(storedRow.id);
    const row = {...storedRow, ...sharedRow};
    const canDispatch = Boolean(sharedRow);
    const dispatch = sharedRow ? sharedRow.dispatch : row.dispatch;
    const tools = element('div', 'row-actions', pill(canDispatch ? '共享中' : '仅本地', canDispatch ? 'used' : ''));
    if (row.category === '已匹配任务' || row.category === '高价值待建档') {
      if (canDispatch || row.in_mcp || row.can_share) tools.append(shareAction(row, !canDispatch && !row.in_mcp));
    }
    const full = element('details', '', element('summary', 'source', '查看切片全文'),
      element('p', 'transcript slice-copy', row.content || '暂无全文'));
    const key = 'full/' + row.id;
    full.open = folds.get(key) || false;
    full.addEventListener('toggle', () => { if (full.isConnected) folds.set(key, full.open); });
    const title = element('strong', 'slice-title', row.title);
    title.tabIndex = -1;
    title.dataset.focusKey = 'slice-title-' + row.id;
    const highlighted = highlightedSlices.get(id)?.has(row.id) || targetSliceId === row.id;
    const card = element('article', 'slice-item' + (highlighted ? ' target' : ''),
      element('div', 'slice-header', title, tools),
      element('p', 'muted', row.category + ' · ' + span(row)), importanceInfo(row),
      !dispatch && row.skip_reason ? element('p', 'skip-reason', '⚪ ' + row.skip_reason.replaceAll('·', ' · ')) : null,
      full, dispatchPanel(row.id, dispatch, canDispatch));
    card.id = 'slice-' + row.id;
    slices.append(card);
  }
  body.append(compactSection('查看全部章节明细与非核心对话（共 ' + item.slices.length + ' 段，含手动派发）',
    'slices/' + id, item.slices.length ? slices : element('p', 'muted', '这条录音暂无章节。'), 'record-slices'));
  const transcript = element('div', 'transcript', item.recording.full_transcript || '这段录音没有可展示的逐字稿。');
  body.append(compactSection('查看完整逐字稿', 'transcript/' + id, transcript, 'record-transcript'));
  return body;
}

async function reanalyzeRecording(id) {
  if (reanalyzeBusy.has(id)) return;
  reanalyzeBusy.add(id);
  renderRecord(id);
  toast('正在按最新画像重新提炼，完成后会自动更新本场议题。');
  try {
    const result = await api('/recordings/' + encodeURIComponent(id) + '/reanalyze', {method: 'POST'});
    details.set(id, result);
    quickPollUntil = Date.now() + 12000;
    toast('本场议题脉络与新焦点提案已更新。');
  } catch (error) {
    toast(error.message);
  } finally {
    reanalyzeBusy.delete(id);
    await refresh(true);
    renderRecord(id);
  }
}

function brainstormControls(dispatch) {
  const controls = element('div', 'brainstorm-controls',
    element('p', 'brainstorm-invite', '弹药已装填完毕，选一个切入角度送进 Codex 开启碰撞：'));
  const angles = element('div', 'angle-options');
  for (const [index, angle] of (dispatch.angles || []).entries()) {
    const control = button('👉 ' + angle.label + ' ↗', () => igniteDispatch(dispatch.id, index), 'angle-button');
    control.title = angle.prompt;
    control.dataset.focusKey = 'angle/' + dispatch.id + '/' + index;
    control.disabled = igniteBusy.has(dispatch.id);
    angles.append(control);
  }
  const thought = element('input', 'text-field brainstorm-thought');
  thought.type = 'text';
  thought.maxLength = 2000;
  thought.placeholder = '或者输入一句你当时的真实念头…';
  thought.setAttribute('aria-label', '一句你当时的真实念头');
  thought.value = thoughtDrafts.get(dispatch.id) || '';
  thought.dataset.focusKey = 'thought/' + dispatch.id;
  thought.disabled = igniteBusy.has(dispatch.id);
  thought.addEventListener('input', () => thoughtDrafts.set(dispatch.id, thought.value));
  thought.addEventListener('compositionstart', () => { composingThought = true; });
  thought.addEventListener('compositionend', () => { composingThought = false; thoughtDrafts.set(dispatch.id, thought.value); });
  const submit = event => {
    event.preventDefault();
    if (!thought.value.trim()) { toast('先选一个角度，或写下一句你想探讨的念头。'); thought.focus(); return; }
    igniteDispatch(dispatch.id, null);
  };
  const form = element('form', 'thought-form', thought);
  const send = element('button', 'button primary ignite-button', '点火开聊 ↗');
  send.type = 'submit';
  send.disabled = igniteBusy.has(dispatch.id);
  form.addEventListener('submit', submit);
  form.append(send);
  controls.append(angles, form);
  return controls;
}

function patchDispatch(id, update) {
  for (const recording of data.recordings) {
    for (const task of recording.dispatches || []) if (task.id === id) Object.assign(task, update);
  }
  for (const row of data.shared) if (row.dispatch?.id === id) Object.assign(row.dispatch, update);
  for (const item of details.values()) {
    for (const task of item.dispatches || []) if (task.id === id) Object.assign(task, update);
    for (const slice of item.slices || []) if (slice.dispatch?.id === id) Object.assign(slice.dispatch, update);
  }
}

async function igniteDispatch(id, angleIndex) {
  if (igniteBusy.has(id)) return;
  const task = data.recordings.flatMap(row => row.dispatches || []).find(row => row.id === id);
  if (!task || !task.awaiting_selection || task.status !== '待派发') return;
  const previous = {...task};
  igniteBusy.add(id);
  patchDispatch(id, {awaiting_selection: 0, status: '待派发', progress_note: '正在把完整原话送进 Codex 准备第一轮推演…'});
  quickPollUntil = Date.now() + 12000;
  render();
  try {
    const result = await api('/dispatches/' + id + '/ignite', {method: 'POST',
      body: JSON.stringify({angle_index: angleIndex, custom_thought: (thoughtDrafts.get(id) || '').trim()})});
    patchDispatch(id, result.dispatch);
    thoughtDrafts.delete(id);
    toast('已将完整原话与所选方向送进 Codex，开场就绪后可进入客户端继续。');
  } catch (error) {
    patchDispatch(id, previous);
    toast(error.message);
  } finally {
    igniteBusy.delete(id);
    await refresh(true);
  }
}

function dispatchPanel(sliceId, dispatch, canDispatch, {core = false} = {}) {
  if (!dispatch && !canDispatch) return null;
  const brainstorm = dispatch?.thread_kind === 'brainstorm';
  const awaiting = brainstorm && dispatch.awaiting_selection && dispatch.status === '待派发';
  const preparing = brainstorm && !dispatch.awaiting_selection && ['待派发', '执行中'].includes(dispatch.status);
  const actions = element('div', 'row-actions dispatch-actions');
  if (dispatch) {
    const stopped = dispatch.result_summary === '已由用户手动停止。' || dispatch.status === '已取消';
    actions.append(pill('@' + dispatch.target_ai, 'dispatch-tag'),
      stopped ? pill('已停止', 'dispatch-pending') : awaiting ? pill('等待选向', 'kind-brainstorm') :
        preparing ? pill('🟡 Codex 准备中', 'dispatch-running') : pill(...(dispatchLabels[dispatch.status] || [dispatch.status])));
    if (['待派发', '执行中'].includes(dispatch.status) && canDispatch && !awaiting) {
      const stop = button('停止', () => stopDispatch(dispatch.id), 'button secondary stop-dispatch');
      stop.dataset.stopId = dispatch.id;
      stop.dataset.focusKey = 'stop/' + dispatch.id + '/' + sliceId;
      stop.disabled = stopBusy.has(dispatch.id);
      actions.append(stop);
    }
  }
  if (canDispatch && !awaiting && (!core || ['待派发', '失败'].includes(dispatch?.status))) {
    for (const [target, label] of [['Codex', ' Codex'], ['Webhook助理', '外部 AI']]) {
      const repeat = target === dispatch?.target_ai && ['已完成', '失败'].includes(dispatch.status);
      const verb = repeat ? (dispatch.status === '失败' ? '重试派发给' : '重新派发给') : '派发给';
      if (core && target !== dispatch.target_ai) continue;
      const control = button(verb + label, () => dispatchSlice(sliceId, target));
      control.dataset.dispatchSlice = sliceId;
      control.dataset.focusKey = sliceId + '/dispatch/' + target;
      control.disabled = dispatchBusy.has(sliceId) || dispatch?.status === '执行中';
      actions.append(control);
    }
  }
  let receipt;
  const resumable = dispatch?.target_ai === 'Codex' && dispatch.session_id;
  if (canDispatch && (dispatch?.result_summary || resumable)) {
    const heading = element('div', 'dispatch-receipt-header', element('strong', '', brainstorm ? 'Codex 开场备课' : 'AI 执行回执'),
      element('span', 'muted', dispatch.target_ai));
    if (dispatch.updated_at) {
      const label = dispatch.status === '已完成' ? '完成于 ' : dispatch.status === '失败' ? '失败于 ' : '更新于 ';
      const time = element('time', '', label + timeStamp(dispatch.updated_at));
      time.dateTime = dispatch.updated_at;
      heading.append(time);
    }
    receipt = element('aside', 'dispatch-receipt', heading,
      !brainstorm && dispatch.status === '已完成' && dispatch.delivery_mode === '复杂任务·先出拆解草案' ?
        element('p', 'draft-note', '已生成一页拆解草案，待你确认推进。') : null,
      dispatch.result_summary ? element('p', 'dispatch-summary', dispatch.result_summary) : null,
      dispatch.output_path ? element('p', 'dispatch-output', '产出路径', element('code', '', dispatch.output_path)) : null);
    if (resumable) {
      const buttons = element('div', 'row-actions dispatch-handoff');
      for (const [surface, label, style] of [
        ['desktop', brainstorm ? '去 Codex 客户端开始碰撞 ↗' : '在 Codex 客户端中打开 ↗', 'button primary dispatch-resume'],
        ['terminal', '系统终端', 'source'],
      ]) {
        const resume = button(label, () => continueCodex(dispatch.id, surface), style);
        resume.dataset.handoffId = dispatch.id;
        resume.dataset.focusKey = sliceId + '/resume/' + surface;
        resume.disabled = handoffBusy.has(dispatch.id) || dispatch.status === '执行中' ||
          (surface === 'desktop' && !['已完成', '失败'].includes(dispatch.status));
        buttons.append(resume);
      }
      receipt.append(buttons);
    }
  }
  const note = preparing ? (dispatch.progress_note || '正在把完整原话送进 Codex 准备第一轮推演…') : dispatch?.progress_note;
  const progress = (dispatch?.status === '执行中' || preparing) && note ? element('p', 'dispatch-progress', note) : null;
  if (progress) progress.setAttribute('role', 'status');
  return element('div', 'dispatch-block', actions, progress, canDispatch && awaiting ? brainstormControls(dispatch) : null, receipt);
}

async function stopDispatch(id) {
  if (stopBusy.has(id)) return;
  stopBusy.add(id);
  document.querySelectorAll('[data-stop-id]').forEach(node => {
    if (node.dataset.stopId === String(id)) node.disabled = true;
  });
  try {
    const result = await api('/dispatches/' + id + '/cancel', {method: 'POST'});
    toast(result.message);
    quickPollUntil = Date.now() + 4000;
  } catch (error) {
    toast(error.message);
  } finally {
    stopBusy.delete(id);
    await refresh(true);
    document.querySelectorAll('[data-stop-id]').forEach(node => {
      if (node.dataset.stopId === String(id)) node.disabled = false;
    });
  }
}

async function dispatchSlice(sliceId, target) {
  if (dispatchBusy.has(sliceId)) return;
  dispatchBusy.add(sliceId);
  const controls = () => [...main.querySelectorAll('[data-dispatch-slice]')].filter(node => node.dataset.dispatchSlice === sliceId);
  controls().forEach(node => { node.disabled = true; });
  try {
    await api('/slices/' + encodeURIComponent(sliceId) + '/dispatch', {
      method: 'POST', body: JSON.stringify({target_ai: target}),
    });
    quickPollUntil = Date.now() + 12000;
    toast('已提交给 ' + target + '。');
  } catch (error) {
    toast(error.message);
  } finally {
    dispatchBusy.delete(sliceId);
    controls().forEach(node => { node.disabled = sharedSlices.get(sliceId)?.dispatch?.status === '执行中'; });
    await refresh(true);
  }
}

async function continueCodex(id, surface) {
  if (handoffBusy.has(id)) return;
  handoffBusy.add(id);
  const controls = () => [...main.querySelectorAll('[data-handoff-id]')].filter(node => node.dataset.handoffId === String(id));
  const request = release_desktop => api('/dispatches/' + id + '/continue-codex', {
    method: 'POST', body: JSON.stringify({surface, release_desktop}),
  });
  controls().forEach(node => { node.disabled = true; });
  try {
    let result = await request(false);
    if (surface === 'desktop') {
      toast(result.message);
      await refresh();
      return;
    }
    if (result.confirm_terminal) {
      if (!window.confirm(result.message + '\n\n已关闭该会话，继续切换到系统终端？')) return;
      result = await request(true);
    }
    if (result.window_opened) {
      toast('已在系统终端拉起 Codex 会话。');
      return;
    }
    try {
      await writeClipboard(result.resume_command);
      toast('已复制恢复命令，可粘贴到本机终端继续。');
    } catch {
      const field = $('resume-command');
      field.value = result.resume_command;
      $('resume-instructions').textContent = '未能打开会话窗口。请复制命令到本机终端执行。';
      resumeDialog.showModal();
      field.focus();
      field.select();
    }
  } catch (error) {
    toast(error.message);
  } finally {
    handoffBusy.delete(id);
    const dispatch = data?.recordings.flatMap(row => row.dispatches || []).find(task => task.id === id) ||
      data?.shared.find(row => row.dispatch?.id === id)?.dispatch;
    controls().forEach(node => {
      node.disabled = dispatch?.status === '执行中' ||
        (node.dataset.focusKey.endsWith('/desktop') && !['已完成', '失败'].includes(dispatch?.status));
    });
  }
}

function shareAction(row, enabled) {
  return button(enabled ? '允许 MCP 共享' : '移出 MCP', async (event) => {
    const control = event.currentTarget;
    control.disabled = true;
    try {
      await api('/slices/' + encodeURIComponent(row.slice_id || row.id) + '/sharing', {
        method: 'PUT', body: JSON.stringify({enabled}),
      });
      if (expanded.has(row.recording_id)) loadDetail(row.recording_id, true);
      await refresh(true);
      toast(enabled ? '已加入 MCP 共享。' : '已收回此切片的 MCP 读取权限。');
    } catch (error) {
      control.disabled = false;
      toast(error.message);
    }
  }, 'button secondary share-button');
}

function makeGroup(label, count, key, open, content, className) {
  const group = element('details', className,
    element('summary', '', label, pill(String(count)), hint()), content);
  group.open = folds.has(key) ? folds.get(key) : open;
  group.addEventListener('toggle', () => folds.set(key, group.open));
  return group;
}

function renderShared() {
  const groups = new Map();
  for (const item of data.shared) {
    if (!groups.has(item.category)) groups.set(item.category, new Map());
    const topics = groups.get(item.category);
    const tag = item.topic_tag || '#未标记主题';
    if (!topics.has(tag)) topics.set(tag, []);
    topics.get(tag).push(item);
  }
  const stack = element('div', 'group-stack');
  let firstCategory = true;
  for (const [category, topics] of groups) {
    let count = 0;
    let firstTopic = true;
    const nesting = element('div', 'group-inner');
    for (const [topic, items] of topics) {
      count += items.length;
      const rows = element('div', 'topic-items');
      for (const item of items) rows.append(element('article', 'slice-item',
        element('div', 'slice-header', element('strong', '', item.title), shareAction(item, false)),
        element('p', 'muted', item.summary || '暂无摘要'), importanceInfo(item),
        !item.dispatch && item.skip_reason ? element('p', 'skip-reason', '⚪ ' + item.skip_reason.replaceAll('·', ' · ')) : null,
        source(item), dispatchPanel(item.slice_id, item.dispatch, true)));
      nesting.append(makeGroup(topic, items.length, category + '/' + topic, firstTopic, rows, 'topic'));
      firstTopic = false;
    }
    stack.append(makeGroup(category, count, category, firstCategory, nesting, 'group'));
    firstCategory = false;
  }
  return [head('MCP 共享总览', '已筛选入库 ' + data.shared.length + ' 条 · 隐私与闲聊已自动剥离'),
    data.shared.length ? stack : empty('暂无允许共享的切片。')];
}

function selectControl(label, choices, value, onChange) {
  const select = element('select');
  select.setAttribute('aria-label', label);
  for (const [name, title] of choices) {
    const option = element('option', '', title);
    option.value = name;
    select.append(option);
  }
  select.value = value;
  select.addEventListener('change', () => {
    onChange(select.value);
    render();
    const replacement = [...main.querySelectorAll('select')].find(node => node.getAttribute('aria-label') === label);
    replacement?.focus();
  });
  return element('div', 'filter', select);
}

async function writeClipboard(text) {
  if (typeof text !== 'string' || !text.trim()) throw new Error('没有可复制的内容。');
  if (navigator.clipboard?.writeText) {
    try { await navigator.clipboard.writeText(text); return; } catch { /* Try the local selection. */ }
  }
  const field = element('textarea', 'copy-buffer');
  field.value = text;
  (document.querySelector('dialog[open]') || document.body).append(field);
  const focused = document.activeElement;
  try {
    field.select();
    if (!document.execCommand('copy')) throw new Error('复制失败。');
  } finally {
    field.remove();
    focused?.focus({preventScroll: true});
  }
}

function copyMenu(row) {
  const menu = element('details', 'copy-menu');
  const toggle = element('summary', 'button secondary', '复制并记账 ', hint());
  const options = element('div', 'copy-options');
  menu.append(toggle, options);
  let generation = 0;
  menu.addEventListener('toggle', async () => {
    const selected = ++generation;
    if (!menu.open) return;
    document.querySelectorAll('.copy-menu[open]').forEach(other => { if (other !== menu) other.open = false; });
    options.replaceChildren(element('p', 'muted', '正在准备切片…'));
    try {
      const result = await api('/slices/' + encodeURIComponent(row.slice_id) + '/clipboard');
      if (!menu.open || generation !== selected) return;
      options.replaceChildren(...aiChoices.map(ai => button(ai, async () => {
        if (menu.dataset.busy) return;
        menu.dataset.busy = 'true';
        try {
          try {
            await writeClipboard(result.content);
          } catch {
            toast('未能复制。请允许浏览器访问剪贴板后重试。');
            return;
          }
          try {
            await api('/slices/' + encodeURIComponent(row.slice_id) + '/manual-use', {
              method: 'POST', body: JSON.stringify({ai_name: ai}),
            });
            menu.open = false;
            if (ledgerStatus === 'important') ledgerStatus = 'all';
            if (ledgerAi !== 'all') ledgerAi = ai;
            await refresh(true);
            toast('切片已复制，已为 ' + ai + ' 记账。');
          } catch (error) {
            toast('文字已复制，记账未完成。' + error.message);
          }
        } finally {
          delete menu.dataset.busy;
        }
      }, '')));
    } catch (error) {
      if (menu.open && generation === selected) options.replaceChildren(element('p', 'muted', error.message));
    }
  });
  return menu;
}

function showEditor(row) {
  editing = row.ledger_id;
  $('conclusion').value = row.absorption_summary || '';
  $('edit-subtitle').textContent = '#' + row.ledger_id + ' · ' + row.ai_name + ' · ' + row.title;
  editDialog.showModal();
  $('conclusion').focus();
}

function useGroups(entries) {
  const groups = new Map();
  for (const entry of entries) {
    if (!groups.has(entry.slice_id)) groups.set(entry.slice_id, {slice: entry, uses: []});
    groups.get(entry.slice_id).uses.push(entry);
  }
  return [...groups.values()];
}

function useTags(uses) {
  const statuses = new Map();
  for (const entry of uses) {
    const verified = entry.status === '已核验吸收';
    statuses.set(entry.ai_name, Boolean(statuses.get(entry.ai_name) || verified));
  }
  return [...statuses].map(([name, verified]) => pill(name + ' · ' + (verified ? '已核验' : '已标记'), verified ? 'used' : ''));
}

function ledgerNote(row) {
  const heading = element('div', 'ledger-note-heading', element('strong', '', row.ai_name),
    element('span', 'muted', '#' + row.ledger_id + ' · ' + timeStamp(row.used_at)),
    pill(row.channel === 'MCP自动' ? 'MCP / 分发回执' : '手动销账', row.channel === 'MCP自动' ? 'dispatch-tag' : ''));
  if (row.channel === '手动一键销账') {
    const edit = button('✎', () => showEditor(row), 'icon-button');
    edit.setAttribute('aria-label', '编辑账目 #' + row.ledger_id + ' 的结论');
    edit.title = '补充或编辑 AI 结论';
    heading.append(edit);
  }
  return element('div', 'ledger-note', heading,
    element('p', row.absorption_summary ? '' : 'muted', row.absorption_summary || '待补充结论'));
}

function ledgerRow(row, uses = []) {
  const title = element('td', '', element('strong', '', row.title), source(row));
  const importance = element('td', '', importanceInfo(row));
  const condition = element('td', '', uses.length ? element('div', 'ledger-tags', useTags(uses)) : pill('未用'));
  const actions = element('div', 'row-actions');
  if (!uses.length || row.can_copy) actions.append(copyMenu(row));
  const result = element('td', '', uses.length ? element('div', 'ledger-notes', uses.map(ledgerNote)) : null,
    actions.childElementCount ? actions : null);
  return element('tr', '', title, importance, condition, result);
}

function renderLedger() {
  const allNames = [...new Set(['Codex', 'Webhook助理', 'ChatGPT', 'Claude', 'Gemini', '豆包', 'Grok', '其他', ...data.ledger.map(row => row.ai_name)])];
  const filters = element('div', 'filter-group',
    selectControl('按状态筛选', [['all', '全部状态'], ['important', '重要未用'], ['used', '已使用']],
      ledgerStatus, value => { ledgerStatus = value; }),
    selectControl('按 AI 筛选', [['all', '全部 AI'], ...allNames.map(name => [name, name])],
      ledgerAi, value => { ledgerAi = value; }),
    selectControl('按来源筛选', [['all', '全部来源'], ['MCP自动', 'MCP / 分发回执'], ['手动一键销账', '手动销账']],
      ledgerChannel, value => { ledgerChannel = value; }));
  const unused = ledgerStatus === 'used' || ledgerAi !== 'all' || ledgerChannel !== 'all' ? [] :
    data.unused.filter(row => ledgerStatus !== 'important' || row.importance !== '低');
  const used = ledgerStatus === 'important' ? [] :
    useGroups(data.ledger.filter(row => (ledgerAi === 'all' || row.ai_name === ledgerAi) &&
      (ledgerChannel === 'all' || row.channel === ledgerChannel)));
  const title = head('AI 使用总账', data.unused.length + ' 条未用 · ' + data.ledger.length + ' 笔使用记录', filters);
  if (!unused.length && !used.length) return [title, empty('当前筛选下没有记录。')];
  const headings = ['内容与溯源', '重要度', '使用状态', 'AI 吸收摘要与操作'].map(label => {
    const entry = element('th', '', label); entry.scope = 'col'; return entry;
  });
  const table = element('table', 'ledger-table',
    element('thead', '', element('tr', '', headings)),
    element('tbody', '', unused.map(row => ledgerRow(row)), used.map(group => ledgerRow(group.slice, group.uses))));
  return [title, element('div', 'table-frame', table)];
}

async function loadZone(category, force = false) {
  if (!force && zoneCache.has(category)) return;
  try {
    zoneCache.set(category, await api('/zone?category=' + encodeURIComponent(category)));
  } catch (error) {
    zoneCache.set(category, {error: error.message});
  }
  if (view === 'zone' && selectedZone === category) render();
}

function renderZone() {
  const content = zoneCache.get(selectedZone);
  const tabs = element('div', 'zone-tabs');
  for (const [category, label] of [['隐私隔离', '隐私本地隔离区'], ['无效闲聊', '闲聊回收站']]) {
    const tab = button(label + ' · ' + (data.zone[category] || 0), () => {
      selectedZone = category;
      loadZone(category, true);
      render();
    }, '');
    tab.setAttribute('aria-pressed', String(selectedZone === category));
    tabs.append(tab);
  }
  const subtitle = selectedZone === '无效闲聊' ? '捞回后转为高价值待建档，默认仅留在本机。' : '仅在本机查看。';
  const blocks = [head('隔离与回收站', subtitle), tabs];
  if (!content) return [...blocks, empty('正在读取…')];
  if (content.error) return [...blocks, empty(content.error), button('重试', () => loadZone(selectedZone, true))];
  if (!content.length) return [...blocks, empty(selectedZone === '隐私隔离' ? '暂无隔离切片。' : '回收站为空。')];
  const rows = content.map(row => {
    const tools = element('div', 'row-actions');
    if (row.category === '无效闲聊') tools.append(button('捞回并入库', async (event) => {
      const control = event.currentTarget;
      control.disabled = true;
      try {
        await api('/slices/' + encodeURIComponent(row.id) + '/recover', {method: 'POST'});
        details.delete(row.recording_id);
        zoneExpanded.delete(row.id);
        await loadZone(selectedZone, true);
        await refresh(true);
        toast('已捞回为高价值待建档，当前仅本机可见。');
      } catch (error) {
        control.disabled = false;
        toast(error.message);
      }
    }, 'button secondary share-button'));
    const preview = zoneExpanded.get(row.id);
    const card = element('article', 'panel zone-card slice-item',
      element('div', 'slice-header', element('strong', '', row.title), tools),
      element('p', '', row.summary), source(row),
      button(preview ? '收起切片' : '查看切片', async () => {
        if (zoneExpanded.has(row.id)) zoneExpanded.delete(row.id);
        else {
          try { zoneExpanded.set(row.id, (await api('/zone/' + encodeURIComponent(row.id))).content); }
          catch (error) { toast(error.message); return; }
        }
        render();
      }, 'source'));
    if (preview) card.append(element('div', 'transcript', preview));
    return card;
  });
  return [...blocks, ...rows];
}

function jobLine(job) {
  const status = pill(stages[job.stage] || job.stage, job.stage === 'failed' ? 'failed' : job.stage === 'complete' ? 'used' : '');
  const label = element('div', 'job-label', element('strong', '', job.filename),
    job.message ? element('small', '', job.message) : null);
  let action;
  if (job.stage === 'complete' && data?.recordings.some(row => row.id === job.recording_id)) {
    action = button('查看录音', () => { if (uploadDialog.open) uploadDialog.close(); navigate('recordings', job.recording_id); }, 'source');
  } else if (job.can_retry) {
    action = button('重试', async () => {
      try { await api('/jobs/' + job.id + '/retry', {method: 'POST'}); await refreshJobs(); }
      catch (error) { toast(error.message); }
    }, 'source');
  }
  return element('div', 'job', status, label, action);
}

function renderJobs(target = $('page-jobs')) {
  if (target) {
    const recent = jobs.filter(job => job.stage !== 'complete' || Date.now() - Date.parse(job.created_at) < 120000);
    target.replaceChildren(...(recent.length ? [element('div', 'job-strip', recent.slice(0, 6).map(jobLine))] : []));
  }
  if (uploadDialog.open) $('dialog-jobs').replaceChildren(...jobs.slice(0, 6).map(jobLine));
}

async function refreshJobs() {
  try {
    const result = await api('/jobs');
    const signature = JSON.stringify(result);
    if (signature === jobsSignature) return;
    const didFinish = result.some(job => job.stage === 'complete' &&
      jobs.some(old => old.id === job.id && old.stage !== 'complete'));
    jobs = result;
    jobsSignature = signature;
    renderJobs();
    if (didFinish) {
      if (view === 'zone') await loadZone(selectedZone, true);
      await refresh(true);
      toast('录音已整理并归档。');
    }
  } catch {
    // Keep the last recorded progress while the local service reconnects.
  }
}

function uploadFile(file) {
  return new Promise((resolve, reject) => {
    const form = new FormData();
    form.append('file', file);
    const request = new XMLHttpRequest();
    request.open('POST', '/api/uploads');
    request.setRequestHeader('X-Ring-Console', '1');
    request.upload.addEventListener('progress', event => {
      if (event.lengthComputable) {
        $('upload-feedback').textContent = file.name + ' · 上传 ' + Math.round(event.loaded / event.total * 100) + '%';
      }
    });
    request.addEventListener('load', () => {
      let result = {};
      try { result = JSON.parse(request.responseText); } catch { /* unreadable error */ }
      if (request.status === 202) resolve(result);
      else reject(new Error(typeof result.detail === 'string' ? result.detail : '上传未完成。'));
    });
    request.addEventListener('error', () => reject(new Error('本机服务暂时连接不上。')));
    request.send(form);
  });
}

async function sendFiles(list) {
  if (uploadBusy || !list.length) return;
  uploadBusy = true;
  $('choose-audio').disabled = true;
  try {
    for (const file of list) {
      $('upload-feedback').textContent = '正在上传 ' + file.name;
      try {
        await uploadFile(file);
        $('upload-feedback').textContent = '已放入待处理队列。';
        await refreshJobs();
      } catch (error) {
        $('upload-feedback').textContent = file.name + ' · ' + error.message;
        toast(error.message);
      }
    }
  } finally {
    uploadBusy = false;
    $('choose-audio').disabled = false;
    $('audio-file').value = '';
  }
}

$('upload-open').addEventListener('click', () => { uploadDialog.showModal(); renderJobs(); });
$('dispatch-open').addEventListener('click', async () => {
  const request = ++perspectiveRequest;
  const form = $('dispatch-config-form');
  form.reset();
  [...form.elements].forEach(control => { control.disabled = true; });
  $('dispatch-config-cancel').disabled = false;
  $('webhook-clear-label').hidden = true;
  $('dispatch-config-error').hidden = true;
  form.setAttribute('aria-busy', 'true');
  dispatchDialog.showModal();
  try {
    const config = await api('/perspective');
    if (request !== perspectiveRequest || !dispatchDialog.open) return;
    $('user-identity').value = config.user_identity;
    $('focus-tasks').value = config.focus_tasks_text;
    $('allow-web-search').checked = config.allow_web_search;
    $('dispatch-auto').checked = config.auto_dispatch;
    $('dispatch-webhook').value = '';
    $('dispatch-webhook').placeholder = config.webhook_url ? '已保存地址，留空保留' : 'https://…';
    $('webhook-clear').checked = false;
    $('webhook-clear-label').hidden = !config.webhook_url;
    [...form.elements].forEach(control => { control.disabled = false; });
  } catch (error) {
    if (request !== perspectiveRequest || !dispatchDialog.open) return;
    $('dispatch-config-error').textContent = error.message + ' 请关闭弹窗后重新打开。';
    $('dispatch-config-error').hidden = false;
  } finally {
    if (request === perspectiveRequest) form.setAttribute('aria-busy', 'false');
  }
});
$('webhook-clear').addEventListener('change', event => { $('dispatch-webhook').disabled = event.target.checked; });
$('dispatch-config-cancel').addEventListener('click', () => dispatchDialog.close());
$('dispatch-config-form').addEventListener('submit', async event => {
  event.preventDefault();
  const form = event.currentTarget;
  if (form.getAttribute('aria-busy') === 'true') return;
  const errorLabel = $('dispatch-config-error');
  const url = $('dispatch-webhook').value.trim();
  const payload = {user_identity: $('user-identity').value.trim(), focus_tasks_text: $('focus-tasks').value,
    allow_web_search: $('allow-web-search').checked, auto_dispatch: $('dispatch-auto').checked};
  if ($('webhook-clear').checked) payload.webhook_url = '';
  else if (url) payload.webhook_url = url;
  form.setAttribute('aria-busy', 'true');
  [...form.elements].forEach(control => { control.disabled = true; });
  errorLabel.hidden = true;
  try {
    const config = await api('/perspective', {method: 'PUT', body: JSON.stringify(payload)});
    data.dispatch_config = {auto_dispatch: config.auto_dispatch, has_webhook: Boolean(config.webhook_url)};
    paintDispatchSettings();
    dispatchDialog.close();
    if (config.auto_dispatch) quickPollUntil = Date.now() + 12000;
    toast(config.privacy_filtered ? '设置已保存，命中隐私词的身份或任务行将仅留在本机。' : '第一视角与分发设置已保存。');
    await refresh(true);
  } catch (error) {
    errorLabel.textContent = error.message;
    errorLabel.hidden = false;
  } finally {
    [...form.elements].forEach(control => { control.disabled = false; });
    $('dispatch-webhook').disabled = $('webhook-clear').checked;
    form.setAttribute('aria-busy', 'false');
  }
});
$('resume-copy').addEventListener('click', async () => {
  const field = $('resume-command');
  try {
    await writeClipboard(field.value);
    resumeDialog.close();
    toast('已复制恢复命令。');
  } catch {
    field.focus();
    field.select();
    $('resume-instructions').textContent = '浏览器无法自动复制。请手动复制已选中的命令。';
  }
});
$('choose-audio').addEventListener('click', () => $('audio-file').click());
$('audio-file').addEventListener('change', event => sendFiles(Array.from(event.target.files)));
$('drop-area').addEventListener('dragover', event => { event.preventDefault(); $('drop-area').classList.add('dragging'); });
$('drop-area').addEventListener('dragleave', event => {
  if (!$('drop-area').contains(event.relatedTarget)) $('drop-area').classList.remove('dragging');
});
$('drop-area').addEventListener('drop', event => {
  event.preventDefault();
  $('drop-area').classList.remove('dragging');
  sendFiles(Array.from(event.dataTransfer.files));
});
$('conclusion-cancel').addEventListener('click', () => editDialog.close());
$('delete-cancel').addEventListener('click', () => deleteDialog.close());
$('delete-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  const identifier = deleting;
  const submit = event.submitter;
  submit.disabled = true;
  $('delete-error').hidden = true;
  try {
    await api('/recordings/' + encodeURIComponent(identifier), {method: 'DELETE'});
    details.delete(identifier);
    expanded.delete(identifier);
    zoneCache.clear();
    zoneExpanded.clear();
    if (targetId === identifier) navigate('recordings');
    deleteDialog.close();
    await refresh(true);
    toast('已删除录音条目和关联记录。');
  } catch (error) {
    $('delete-error').textContent = error.message;
    $('delete-error').hidden = false;
  } finally {
    submit.disabled = false;
  }
});
$('edit-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  const submit = event.submitter;
  submit.disabled = true;
  try {
    await api('/ledger/' + editing, {method: 'PATCH', body: JSON.stringify({summary: $('conclusion').value})});
    editDialog.close();
    await refresh(true);
    toast('已保存这条结论。');
  } catch (error) {
    toast(error.message);
  } finally {
    submit.disabled = false;
  }
});
document.addEventListener('click', (event) => {
  document.querySelectorAll('.copy-menu[open]').forEach(menu => { if (!menu.contains(event.target)) menu.open = false; });
});
document.querySelectorAll('[data-view]').forEach(node => node.addEventListener('click', () => navigate(node.dataset.view)));
window.addEventListener('hashchange', applyRoute);
applyRoute();
refresh();
refreshJobs();
setInterval(refreshJobs, 1800);
