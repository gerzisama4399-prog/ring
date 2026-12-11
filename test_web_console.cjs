// Dev-only browser checks. Uses an installed Playwright/Chrome; the console has no runtime dependencies.
const assert = require('node:assert/strict');
const {chromium} = require('playwright');
const origin = process.env.RING_TEST_ORIGIN || 'http://127.0.0.1:8000';
const clone = value => JSON.parse(JSON.stringify(value));

async function main() {
  const browser = await chromium.launch({channel: 'chrome', headless: true});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  const errors = [], requests = [], violations = [], external = [];
  page.on('pageerror', error => errors.push(error.message));
  page.on('console', message => { if (message.type() === 'error') errors.push(message.text()); });
  page.on('request', request => { if (!request.url().startsWith(origin + '/')) external.push(request.url()); });
  await page.exposeFunction('collectCSP', value => violations.push(value));
  await page.addInitScript(() => document.addEventListener('securitypolicyviolation', event => {
    window.collectCSP({directive: event.violatedDirective, uri: event.blockedURI});
  }));
  const slices = [0, 1, 2, 3].map(i => ({id: 'slice-' + i, slice_id: 'slice-' + i, recording_id: 'fixture',
    recording_filename: '讨论样本.wav', title: '章节' + i, summary: '安全摘要', content: '第' + i + '段完整原话。<img src=x onerror=alert(1)>',
    category: '高价值待建档', in_mcp: 1, can_share: true, topic_tag: '#原型', importance: '高',
    importance_reason: '核心方向有明确启发', skip_reason: '', start_time: '00:0' + i + ':00.000', end_time: '00:0' + i + ':50.000'}));
  const base = {target_ai: 'Codex', trigger_mode: '自动分派', status: '待派发', session_id: '', result_summary: '',
    output_path: '', progress_note: '', created_at: '2026-12-10', updated_at: '2026-12-10', use_web_search: 0,
    delivery_mode: '直接交付成品', arc_origin: '从一个尚未想清的困惑开始', arc_shift: '导师从使用者的阻力切入',
    arc_insight: '先用最小实验验证方向', task_prompt: '讨论原型方向'};
  const brain = {...base, id: 101, slice_id: 'slice-1', slice_ids: ['slice-0', 'slice-1'], task_title: '用最小实验拆开用户阻力',
    thread_kind: 'brainstorm', awaiting_selection: 1, angles: [{label: '从用户阻力切入', prompt: '推演用户阻力'},
      {label: '比较路线成本', prompt: '比较最小验证路径'}], slices: slices.slice(0, 2)};
  const execution = {...base, id: 102, slice_id: 'slice-2', slice_ids: ['slice-2'], task_title: '准备访谈提纲',
    thread_kind: 'execution', awaiting_selection: 0, status: '执行中', progress_note: '正在撰写任务产物文件…', angles: [], slices: [slices[2]]};
  const completed = {...base, id: 103, slice_id: 'slice-3', slice_ids: ['slice-3'], task_title: '已有碰撞开场',
    thread_kind: 'brainstorm', awaiting_selection: 0, status: '已完成', session_id: 'fixture-session',
    result_summary: '我读完了完整原话，核心转向是先验证用户阻力。你想先验证哪一个假设？', angles: [], slices: [slices[3]]};
  const tasks = [brain, execution, completed];
  let focus = [{task_index: 1, label: '原型设计', topic_tag: '#原型设计', focus_line: '原型设计'}];
  let proposals = [{id: 201, topic_tag: '新感知方向', focus_line: '探索新的感知范式', reason: '出现了深入的架构转向'},
    {id: 202, topic_tag: '#临时事务', focus_line: '临时讨论事项', reason: '测试忽略'}];
  let recordingTitle = '讨论样本.wav';
  let igniteDelay = 0;
  const perspective = () => ({active_focus_tasks: focus, active_focus_tags: focus.map(item => item.topic_tag),
    persona_proposals: proposals, persona_digest: '负责交互原型与研究'});
  const state = () => ({recordings: [{id: 'fixture', filename: recordingTitle, recorded_at: '2026-12-10', duration_sec: 360,
      summary: '本场深入讨论原型设计', valid_count: 4, dispatches: tasks}],
    shared: slices.map(row => ({...row, dispatch: tasks.find(task => task.slice_ids.includes(row.id))})),
    ledger: [], zone: {}, watcher_running: true, dispatch_config: {auto_dispatch: true, has_webhook: false}, ...perspective()});
  const detail = () => ({recording: {id: 'fixture', filename: recordingTitle, full_transcript: '整场原始逐字稿'}, slices,
    dispatches: tasks, dispatch_config: {auto_dispatch: true, has_webhook: false}, ...perspective()});
  await page.route('**/api/**', async route => {
    const request = route.request();
    const path = new URL(request.url()).pathname;
    let body;
    if (request.method() !== 'GET') {
      assert.equal(request.headers()['x-ring-console'], '1');
      body = request.postDataJSON();
      requests.push({path, method: request.method(), body});
    }
    let result;
    if (path === '/api/state') result = state();
    else if (path === '/api/jobs') result = [];
    else if (path === '/api/recordings/fixture') result = detail();
    else if (path === '/api/perspective') result = {user_identity: '负责原型研究', focus_tasks_text: '原型设计',
      auto_dispatch: true, allow_web_search: true, webhook_url: ''};
    else if (/\/persona\/proposals\/\d+\/(accept|dismiss)$/.test(path)) {
      const id = Number(path.split('/')[4]);
      if (path.endsWith('/accept')) focus.push({task_index: 4, label: '新的感知范式', topic_tag: '#新的感知范式', focus_line: '新的感知范式'});
      proposals = proposals.filter(item => item.id !== id);
      result = perspective();
    } else if (path === '/api/persona/focus/1') { focus = focus.filter(item => item.task_index !== 1); result = perspective(); }
    else if (path === '/api/dispatches/101/ignite') {
      if (igniteDelay) await new Promise(resolve => setTimeout(resolve, igniteDelay));
      Object.assign(brain, {awaiting_selection: 0, status: '执行中', progress_note: '正在准备碰撞开场…'});
      result = {dispatch: clone(brain)};
    } else if (path.endsWith('/cancel')) {
      const task = tasks.find(item => item.id === Number(path.split('/')[3]));
      Object.assign(task, {status: '失败', result_summary: '已由用户手动停止。', progress_note: '已停止'});
      result = {dispatch: task, message: '已停止'};
    } else if (path.endsWith('/continue-codex')) result = {desktop_opened: true, message: '已请求打开 Codex 会话。'};
    else if (path.endsWith('/reanalyze')) { brain.arc_insight = '按最新重心更新的核心结论'; result = detail(); }
    else throw new Error('Unexpected endpoint ' + path);
    await route.fulfill({status: 200, contentType: 'application/json', body: JSON.stringify(result)});
  });
  try {
    await page.goto(origin);
    await page.locator('.focus-chip').waitFor();
    await page.getByRole('button', {name: /讨论样本.wav/}).first().click();
    await page.locator('#task-101').waitFor();
    assert.equal(await page.locator('.arc-card').count(), 3);
    assert.equal(await page.locator('.record-slices').getAttribute('open'), null);
    assert.equal(await page.locator('.record-transcript').getAttribute('open'), null);
    await page.locator('#task-101 .evidence-capsule').first().click();
    assert.equal(await page.locator('#task-101 .evidence-copy').first().textContent(), slices[0].content);
    assert.equal(await page.locator('#task-101 img').count(), 0, 'Transcript must remain plain text');
    const thought = page.locator('#task-101 .brainstorm-thought');
    await thought.fill('我更担心验证成本');
    await thought.evaluate(node => node.setSelectionRange(4, 4));
    recordingTitle = '讨论样本.wav · 刷新';
    await page.waitForTimeout(2400);
    assert.equal(await page.locator('#task-101 .brainstorm-thought').inputValue(), '我更担心验证成本');
    assert.equal(await page.locator('#task-101 .brainstorm-thought').evaluate(node => node.selectionStart), 4);
    assert.equal(await page.locator('#task-101 .evidence-item').first().getAttribute('open'), '');
    await page.getByRole('button', {name: '编辑我的身份与核心重心'}).click();
    await page.locator('#dispatch-dialog[open]').waitFor();
    await page.locator('#dispatch-config-cancel').click();
    await page.getByRole('button', {name: '＋纳入', exact: true}).first().click();
    await page.locator('[data-proposal-id="201"]').waitFor({state: 'detached'});
    assert.match(await page.locator('.focus-bar').textContent(), /新的感知范式/);
    await page.getByRole('button', {name: '× 只是临时杂事', exact: true}).click();
    await page.locator('.focus-proposal').waitFor({state: 'detached'});
    await page.getByRole('button', {name: '移除核心重心：原型设计'}).click();
    await page.getByRole('button', {name: '移除核心重心：原型设计'}).waitFor({state: 'detached'});
    igniteDelay = 350;
    await page.locator('#task-101 .angle-button').first().click();
    await page.locator('#task-101 .dispatch-progress').waitFor();
    assert.match(await page.locator('#task-101').textContent(), /完整原话|准备碰撞开场/);
    assert.equal(await page.locator('#task-101 .angle-button').count(), 0);
    await page.waitForTimeout(650);
    assert.equal(requests.filter(item => item.path.endsWith('/ignite')).length, 1);
    assert.deepEqual(requests.find(item => item.path.endsWith('/ignite')).body,
      {angle_index: 0, custom_thought: '我更担心验证成本'});
    Object.assign(brain, {status: '已完成', session_id: 'fixture-session', result_summary: completed.result_summary, progress_note: ''});
    await page.locator('#task-101 .dispatch-resume').waitFor();
    assert.match(await page.locator('#task-101 .dispatch-resume').textContent(), /去 Codex 客户端开始碰撞/);
    assert.match(await page.locator('#task-101 .dispatch-summary').textContent(), /核心转向/);
    await page.locator('#task-101 .dispatch-resume').click();
    await page.getByText('已请求打开 Codex 会话。', {exact: true}).waitFor();
    await page.locator('#task-102 .stop-dispatch').click();
    await page.getByText('已停止', {exact: true}).first().waitFor();
    await page.getByRole('button', {name: '🔄 重新提炼脉络'}).click();
    await page.getByText('按最新重心更新的核心结论', {exact: true}).waitFor();
    // Custom-only ignition uses null, including Enter submission; no invented angle selection.
    Object.assign(brain, {status: '待派发', awaiting_selection: 1, session_id: '', result_summary: ''});
    recordingTitle = '讨论样本.wav · 自定义';
    await page.locator('#task-101 .brainstorm-thought').waitFor();
    await page.locator('#task-101 .brainstorm-thought').fill('先讨论最小可证伪实验');
    await page.locator('#task-101 .brainstorm-thought').press('Enter');
    await page.waitForTimeout(650);
    assert.deepEqual(requests.filter(item => item.path.endsWith('/ignite')).at(-1).body,
      {angle_index: null, custom_thought: '先讨论最小可证伪实验'});
    await page.setViewportSize({width: 390, height: 844});
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
    assert.deepEqual(errors, []);
    assert.deepEqual(violations, []);
    assert.deepEqual(external, []);
    console.log(JSON.stringify({passed: true, checks: ['画像无刷新接纳/忽略/移除', '原话就地展开与折叠保持',
      '轮询保持输入与光标', '角度与真实念头点火', '备课回执与客户端入口', '停止与重新提炼', '窄屏布局',
      '原话按纯文本渲染', '零JS错误', '零CSP违规', '零外部请求']}));
  } finally { await browser.close(); }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
