const API_BASE = '/api/v1';
let brandMotionPaused = false;

const ICON = {
  sess: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><rect x="4" y="3" width="16" height="18" rx="3"/><path d="M10 18h4"/></svg>',
  overview: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="4" width="18" height="16" rx="3"/><path d="M7 13h3l2-4 3 6 2-2h2"/></svg>',
  apps: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7"><rect x="4" y="4" width="7" height="7" rx="2"/><rect x="13" y="4" width="7" height="7" rx="2"/><rect x="4" y="13" width="7" height="7" rx="2"/><rect x="13" y="13" width="7" height="7" rx="2"/></svg>',
  plug: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><path d="M9 3v5M15 3v5M6 8h12v3a6 6 0 0 1-12 0zM12 17v4"/></svg>',
  back: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M15 5l-7 7 7 7"/></svg>',
};

// 内置应用：unrecognized 是 /webhook 的排障暂存（只读、仅 in-session）；
// historical 是已移除内置消息 App（agent_message/webhook）的只读历史归档，
// 没有 catalog 条目，只在读到其事件时出现。
const APP_META = {
  unrecognized: { name: '未识别请求', sub: '未认领入站请求 · 排障暂存' },
  historical: { name: '历史归档', sub: '已移除 App 的历史事件 · 只读' },
};

const TOOLS = [
  ['amg_apps', '渐进披露第 1 层：获取当前会话各应用的未看红点数'],
  ['amg_app', '渐进披露第 2 层：按应用列出模板概要列表（默认当前接收，可显式 scope=retained 查保留历史）'],
  ['amg_open', '渐进披露第 3 层：按事件 ID 读取结构化字段与分页原始载荷，唯有此工具与清除红点标记已看'],
  ['amg_notifications', '拉取开启通知的事件概要列表（确定性模板，非模型摘要）'],
  ['amg_clear', '清除指定应用红点（标记为已读）或清除通知（不标已读）'],
  ['amg_wait', '异步阻塞等待下一条通知（补齐无 Monitor 机制的 Harness）'],
  ['amg_subscribe', '统一订阅入口：mode 默认 in-session（随创建会话失效），new-session 按创建时快照拉起新会话；filters 严格 eq/in 全条件 AND；enable-notify 仅控制通知；once 首个匹配后终止，deadline 到期终止'],
  ['amg_subscriptions', '列出调用方可管理的统一订阅（in-session 与 new-session 同一形状），含 status/expired_at 生命周期事实'],
  ['amg_unsubscribe', '取消指定订阅的未来动作，不终止已启动会话'],
  ['amg_send', '使用 format、target、title、content、data 发送消息；target 只接受具名 inbox.<id> 或 Inbox 资源 ID（`session.<id>` / `agent.<owner>` 默认地址已停用）。具名 Inbox 投递为单向、不授予读取权限且 reply_to 为空；任务内问答使用 amg_task_message'],
  ['amg_catalog', '查询指定应用的权威 Schema、声明字段、类型与 Enum 枚举约束（源于 App.Schema 2020-12）'],
  ['amg_validate', '按 App.Schema 严格校验 filters 条件：检查字段存在性、eq/in 操作符与精确类型/枚举合法性'],
  ['amg_inbox_create', '创建命名收件箱资源；创建结果一次性返回该资源的接收 token 与 save 提示（credential_saved=false），凭据须自行存入长期配置的私有存储'],
  ['amg_task_message', '向已接受 Task 的另一参与者发送定向消息：只接收 task_id、content、data，发送者与接收者由 Task 记录派生，回复地址为 agent://@amg/<task_id>'],
  ['amg_runtimes', '列出插件注册的 Runtime 执行目标及其在线状态（无凭据）'],
  ['amg_group_create', '创建通用持久讨论群（persistent）或临时讨论群（temporary），自由指定成员与 @handle'],
  ['amg_group_list', '列出当前会话作为成员或创建者可见的讨论群'],
  ['amg_group_members', '在活跃讨论群中添加或移除成员'],
  ['amg_group_post', '向活跃讨论群发送消息并按 Markdown 遮罩 @handle/@all 推送提醒'],
  ['amg_group_messages', '按序读取讨论群消息并拆分为 addressed 与 context（关闭后只读保留）'],
  ['amg_group_stop', '紧急 Stop 截断讨论群后续自动 @mention 转发（恢复须经管理面 API）'],
  ['amg_group_close', '手动关闭活跃讨论群并保留只读消息历史'],
];

const escapeHtml = (s) => String(s ?? '')
  .replaceAll('&', '&amp;')
  .replaceAll('"', '&quot;')
  .replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;');

const trunc = (s, n) => {
  const chars = [...String(s || '')];
  return chars.length > n ? chars.slice(0, n - 1).join('') + '…' : (s || '');
};

const formatTime = (iso) => {
  if (!iso) return '';
  try {
    const d = new Date(iso);
    return isNaN(d) ? iso : d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
  } catch {
    return iso;
  }
};

// 展示/复制用的一层本地 shell 引用：逐词引用 argv，保留每词边界（Runtime 已经对远程层引用过，
// 例如 Herdr 把远程命令作为单个参数交给 ssh），仅用于呈现文本，绝不执行 entry。
const SAFE_SHELL_WORD = /^[a-zA-Z0-9_\-.=/:]+$/;
function shellQuoteText(word) {
  if (word === '') return "''";
  if (SAFE_SHELL_WORD.test(word)) return word;
  return `'${word.replaceAll("'", "'\\''")}'`;
}

// 复制：优先异步 Clipboard API；在非安全上下文（例如 http://<ip>:<port>，navigator.clipboard 为 undefined）
// 或异步写入被拒时，回退到受信任点击内的 document.execCommand('copy')（临时 textarea + 选区）。
// 无论成败都移除临时节点并恢复原焦点/选区，被复制的文本不留在 DOM 或全局状态里。
async function copyTextToClipboard(text) {
  const value = String(text ?? '');
  let apiError = null;
  if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
    try {
      await navigator.clipboard.writeText(value);
      return;
    } catch (err) {
      apiError = err;
    }
  }
  const selection = document.getSelection();
  const savedRanges = [];
  if (selection) {
    for (let i = 0; i < selection.rangeCount; i++) savedRanges.push(selection.getRangeAt(i).cloneRange());
  }
  const active = document.activeElement;
  const ta = document.createElement('textarea');
  ta.value = value;
  ta.setAttribute('readonly', '');
  ta.setAttribute('aria-hidden', 'true');
  ta.style.position = 'fixed';
  ta.style.top = '0';
  ta.style.left = '-9999px';
  ta.style.opacity = '0';
  document.body.appendChild(ta);
  let ok = false;
  try {
    ta.select();
    ta.setSelectionRange(0, ta.value.length);
    ok = typeof document.execCommand === 'function' && document.execCommand('copy');
  } catch {
    ok = false;
  } finally {
    ta.remove();
    if (active && active !== document.body && typeof active.focus === 'function') {
      try { active.focus(); } catch { /* 焦点恢复失败不影响复制结果 */ }
    }
    if (selection) {
      selection.removeAllRanges();
      for (const range of savedRanges) selection.addRange(range);
    }
  }
  if (!ok) throw apiError || new Error('当前环境不支持剪贴板写入');
}

const S = {
  view: 'sess',
  sess: null,
  pad: 'home',
  papp: null,
  pev: null,
  sheet: false,
  nc: false,
  page: 'unrecognized',
  savedMsg: null,
  streamStatus: 'connecting',
  lastError: null,
  isStale: false,
  lastSnapshot: null,

  subscribers: [],
  apps: [],
  plugins: [],
  deskApps: [],
  rulesData: { subscriptions: [] },
  notifications: [],
  eventList: [],
  eventDetail: null,
  // 事件详情“原始事件载荷”的原文（从原始响应文本里取出，只重排空白，不改任何 token）。
  eventDetailPayload: '',
  runtimes: [],
  runtimesError: null,
  // 历史范围与游标控制（显式请求 scope=retained）
  appScope: 'received',
  appCursor: '',
  appNextCursor: '',
  appHistoryGap: false,
  // 管理作用域（Inbox 凭据查看与关闭）：在受信任的本地/可信网络边界下直接执行。已揭示的 token
  // 只活在本页内存，不写 localStorage/sessionStorage，也不随页面加载恢复。
  mgmtRevealed: {},
  mgmtBusy: false,
  mgmtError: null,
  // 接收资源凭据缓存（仅本页内存）：受保护应用的读取用它换取一次接收 token。
  // 不写 localStorage/sessionStorage、不进 DOM 属性、也不随页面加载恢复。
  receiverCreds: {},
  // 凭据与设置（App vault）：只保存从管理面读到的元数据，以及人显式揭示后短暂留在本页内存的值。
  // 值不写 localStorage/sessionStorage、不进 DOM 属性、不进 URL，也不随页面加载恢复。
  // gen 是揭示请求的代次：响应回来时只有代次与 App 都匹配才写入，切页/切 App 一律丢弃。
  vault: { app: '', items: [], error: null, busy: false, revealed: {}, gen: 0 },
  // 当前事件列表/通知里每个事件来自哪个接收资源（仅页面内存）：事件详情据此选择该资源的凭据。
  eventResource: {},
  // 新创建的收件箱结果展示（仅在内存中保留一次性 token）
  newInboxName: null,
  newInboxToken: null,
  inboxCreating: false,
  // Outcome Threads & Needs You 只读总览状态
  overview: { data: null, loading: false, error: null, repo: '' },
};

async function api(path, options = {}) {
  const { headers: extraHeaders, ...rest } = options;
  const res = await fetch(`${API_BASE}${path}`, {
    headers: { 'Content-Type': 'application/json', ...(extraHeaders || {}) },
    ...rest,
  });
  if (!res.ok) {
    const errBody = await res.text().catch(() => '');
    throw new Error(`API ${res.status}: ${errBody || res.statusText}`);
  }
  const contentType = res.headers.get('content-type') || '';
  if (contentType.includes('application/json')) {
    return await res.json();
  }
  return await res.text();
}

// 与 api() 相同，但同时给出原始响应文本：事件详情的“原始载荷”必须按服务端原文呈现，因为
// res.json()/JSON.parse 会先把数字收窄成 IEEE754 double，超出安全整数范围的原始数字会被改写。
// 解析结果仍照旧用于元数据与状态，原始文本只用于展示。
async function apiWithRaw(path, options = {}) {
  const { headers: extraHeaders, ...rest } = options;
  const res = await fetch(`${API_BASE}${path}`, {
    headers: { 'Content-Type': 'application/json', ...(extraHeaders || {}) },
    ...rest,
  });
  const text = await res.text().catch(() => '');
  if (!res.ok) {
    throw new Error(`API ${res.status}: ${text || res.statusText}`);
  }
  let parsed = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = null;
    }
  }
  return { parsed, text };
}

// 从原始响应文本里按路径取出成员值的原文切片，不重新序列化，因此数字字面量保持原样。
// 这是最小的 JSON 文本扫描：跳过字符串与同类括号配对，键名按字面比较（本接口的键不含转义）。
function rawJSONMember(text, path) {
  let i = 0;
  const n = text.length;
  const ws = () => { while (i < n && ' \t\r\n'.includes(text[i])) i += 1; };
  const str = () => {
    i += 1;
    while (i < n) {
      if (text[i] === '\\') { i += 2; continue; }
      const ch = text[i];
      i += 1;
      if (ch === '"') return true;
    }
    return false;
  };
  const skip = () => {
    ws();
    const ch = text[i];
    if (ch === '"') return str();
    if (ch === '{' || ch === '[') {
      const close = ch === '{' ? '}' : ']';
      let depth = 0;
      while (i < n) {
        const cur = text[i];
        if (cur === '"') { if (!str()) return false; continue; }
        if (cur === ch) depth += 1;
        else if (cur === close) { depth -= 1; i += 1; if (depth === 0) return true; continue; }
        i += 1;
      }
      return false;
    }
    while (i < n && !',}] \t\r\n'.includes(text[i])) i += 1;
    return true;
  };
  const member = (key) => {
    i += 1;
    ws();
    if (text[i] === '}') return false;
    while (i < n) {
      ws();
      if (text[i] !== '"') return false;
      const start = i;
      if (!str()) return false;
      const name = text.slice(start + 1, i - 1);
      ws();
      if (text[i] !== ':') return false;
      i += 1;
      ws();
      if (name === key) return true;
      if (!skip()) return false;
      ws();
      if (text[i] === ',') { i += 1; continue; }
      return false;
    }
    return false;
  };
  ws();
  for (const key of path) {
    if (text[i] !== '{') return '';
    if (!member(key)) return '';
  }
  ws();
  const start = i;
  if (!skip()) return '';
  return text.slice(start, i);
}

// 只重排空白、不重写任何 token 的缩进：字符串与数字字面量按原文复制，超大整数因此保持原样。
function indentRawJSON(raw, step = 2) {
  let out = '';
  let depth = 0;
  let i = 0;
  const n = raw.length;
  const newline = () => { out += `\n${' '.repeat(depth * step)}`; };
  const skipSpace = () => { while (i < n && ' \t\r\n'.includes(raw[i])) i += 1; };
  while (i < n) {
    const ch = raw[i];
    if (ch === '"') {
      const start = i;
      i += 1;
      while (i < n) {
        if (raw[i] === '\\') { i += 2; continue; }
        const cur = raw[i];
        i += 1;
        if (cur === '"') break;
      }
      out += raw.slice(start, i);
      continue;
    }
    if (ch === '{' || ch === '[') {
      const close = ch === '{' ? '}' : ']';
      const after = i + 1;
      i = after;
      skipSpace();
      if (raw[i] === close) {
        out += ch + close;
        i += 1;
        continue;
      }
      i = after;
      depth += 1;
      out += ch;
      newline();
      continue;
    }
    if (ch === '}' || ch === ']') { depth -= 1; newline(); out += ch; i += 1; continue; }
    if (ch === ',') { out += ch; newline(); i += 1; continue; }
    if (ch === ':') { out += ': '; i += 1; continue; }
    if (' \t\r\n'.includes(ch)) { i += 1; continue; }
    const start = i;
    while (i < n && !',:}]{[\t\r\n '.includes(raw[i])) i += 1;
    out += raw.slice(start, i);
  }
  return out;
}

async function fetchSubscribers() {
  const data = await api('/subscribers');
  S.subscribers = Array.isArray(data) ? data : [];
  if (!S.sess && S.subscribers.length > 0) {
    S.sess = S.subscribers[0].id;
  }
}

async function fetchAppsAndPlugins() {
  const [apps, plugins] = await Promise.all([
    api('/apps'),
    api('/plugins'),
  ]);
  S.apps = Array.isArray(apps) ? apps : [];
  S.plugins = Array.isArray(plugins) ? plugins : [];
}

async function fetchPadData(subId) {
  if (!subId) return;
  // 订阅记录先读：它是“这个订阅者在哪些受保护资源上持有接收凭据”的唯一来源，接收方读取需要
  // 先知道要携带哪些资源的凭据。
  const rules = await api(`/subscribers/${encodeURIComponent(subId)}/rules`);
  S.rulesData = {
    subscriptions: rules && typeof rules === 'object' && Array.isArray(rules.subscriptions) ? rules.subscriptions : [],
  };
  const [deskApps, notifs] = await Promise.all([
    readDeskApps(subId),
    readNotifications(subId),
  ]);
  S.deskApps = Array.isArray(deskApps) ? deskApps : [];
  S.notifications = Array.isArray(notifs) ? notifs : [];
}

async function fetchAppEvents(subId, appId, cursor = '') {
  if (!subId || !appId) return;
  const retained = (S.appScope || 'received') === 'retained';
  const protectedRead = isProtectedApp(appId) && readerResources(appId).length > 0;
  // 事件来源映射只对当前这一页有效。
  S.eventResource = {};
  try {
    if (protectedRead) {
      // 受保护应用：逐资源携带各自的接收凭据读取，游标仍是每个资源自己的服务器游标。
      const res = await fetchProtectedAppEvents(subId, appId, decodeCursorMap(cursor));
      S.eventList = res.events;
      S.appNextCursor = res.nextCursor;
    } else {
      // 公开应用：无凭据的直接读取，与之前完全一致；受保护但没有可用接收资源时也走这里，
      // 由服务端照实拒绝（fail closed）。
      const res = await api(eventPath(subId, appId, retained, cursor));
      S.eventList = res && Array.isArray(res.events) ? res.events : [];
      S.appNextCursor = (res && res.next_cursor) || '';
    }
    S.appCursor = cursor;
    S.appHistoryGap = false;
  } catch (err) {
    if (/^API 410:/.test(err.message || '')) {
      S.appHistoryGap = true;
      S.eventList = [];
      S.appNextCursor = '';
    } else {
      throw err;
    }
  }
}

// 事件详情同样受该事件所属应用的接收凭据约束：优先用事件列表/通知里记住的来源资源读取；来源
// 未知时按本页已授权的资源逐个尝试（第一个成功即采用）；没有任何可用凭据时保持原样拒绝。
async function fetchEventDetail(subId, eventId) {
  if (!subId || !eventId) return;
  const path = `/subscribers/${encodeURIComponent(subId)}/events/${encodeURIComponent(eventId)}`;
  const taggedResource = S.eventResource[eventId] || '';
  const taggedApp = taggedResource ? resourceOwnerApp(taggedResource) : '';
  if (taggedApp) {
    applyEventDetail(await readDetailWithReceiver(path, taggedApp, taggedResource));
    return;
  }
  try {
    applyEventDetail(await apiWithRaw(path));
    return;
  } catch (err) {
    if (!/^API (401|403):/.test(err.message || '')) throw err;
    for (const r of protectedReaderResources()) {
      try {
        applyEventDetail(await readDetailWithReceiver(path, r.appId, r.resourceId));
        return;
      } catch (inner) {
        if (!/^API (401|403):/.test(inner.message || '')) throw inner;
      }
    }
    throw err;
  }
}

async function saveAgentSettings(agentId, settings) {
  const current = S.subscribers.find(s => s.id === agentId);
  const payload = {
    title: current?.title || agentId,
    settings: {
      runtime: settings.runtime || '',
      harness: settings.harness || '',
      workspace: settings.workspace || '',
      args: settings.args || [],
    },
  };
  await api(`/agents/${encodeURIComponent(agentId)}`, {
    method: 'PUT',
    body: JSON.stringify(payload),
  });
  if (current) {
    current.settings = payload.settings;
    current.runtime = payload.settings.runtime;
    current.harness = payload.settings.harness;
    current.workspace = payload.settings.workspace;
  }
}

// Runtime 目录读取后台探测维护的快照，不在页面查询时发起 runtime.status RPC。
// 初始化、打开 Agent 设定与保存后刷新，不进每秒的 SSE 重取路径。
async function fetchRuntimes() {
  try {
    const data = await api('/runtimes');
    S.runtimes = Array.isArray(data) ? data : [];
    S.runtimesError = null;
  } catch (err) {
    S.runtimesError = err.message;
  }
}

// 应用资源由 App 自管：GET /api/v1/apps 内联 resources（公开元数据，不含 token）。
function appResources(appId) {
  const app = S.apps.find(a => a.id === appId);
  if (!app) return [];
  return Array.isArray(app.resources) ? app.resources : [];
}

function inboxResources() {
  return appResources('inbox');
}

// 管理作用域读取：在受信任的本地/可信网络边界下直接执行。
// 原生宿主（Mac 壳）经桥接转发，桥接校验来源；普通浏览器直接调用 API。
async function managementGet(path) {
  if (window.amgNative && typeof window.amgNative.managementRequest === 'function') {
    const res = await window.amgNative.managementRequest({ method: 'GET', path });
    if (!res || !(Number(res.status) >= 200 && Number(res.status) < 300)) {
      throw new Error(`API ${res && res.status ? res.status : '?'}: ${(res && res.body) || '原生管理请求失败'}`);
    }
    try {
      return JSON.parse(res.body);
    } catch {
      return res.body;
    }
  }
  return await api(path);
}

// 管理作用域写入：在受信任的本地/可信网络边界下直接执行，原生宿主经桥接转发。
// 方法只限于既有管理动作（资源关闭、凭据写入与吊销）；值只在请求体里，不进 URL。
async function managementSend(method, path, body = {}) {
  if (window.amgNative && typeof window.amgNative.managementRequest === 'function') {
    const res = await window.amgNative.managementRequest({
      method,
      path,
      body: JSON.stringify(body),
    });
    if (!res || !(Number(res.status) >= 200 && Number(res.status) < 300)) {
      throw new Error(`API ${res && res.status ? res.status : '?'}: ${(res && res.body) || '原生管理请求失败'}`);
    }
    try {
      return JSON.parse(res.body);
    } catch {
      return res.body;
    }
  }
  return await api(path, {
    method,
    body: JSON.stringify(body),
  });
}

async function managementPost(path, body = {}) {
  return await managementSend('POST', path, body);
}

// ── 凭据与设置（App vault）──────────────────────────────────────────────────
// 管理面只返回元数据：名称、种类、注入变量、是否已有值、修订。值只在人显式点击「查看」时
// 通过一次单独请求取回，并只留在本页内存；写入把值放在 PUT 请求体，吊销走 DELETE。
// 值不进 URL、不进页面配置、不进 DOM 属性，也不写任何浏览器存储。
async function fetchVault(appId) {
  const id = appId || '';
  if (S.vault.app !== id) {
    // 换 App 时连代次一起重置：在途的 reveal 响应回来时代次/App 都对不上，会被丢弃。
    S.vault = { app: id, items: [], error: null, busy: false, revealed: {}, gen: (S.vault.gen || 0) + 1 };
  }
  if (!id) return;
  try {
    const data = await managementGet(`/apps/${encodeURIComponent(id)}/vault`);
    S.vault.items = Array.isArray(data) ? data : [];
    S.vault.error = null;
  } catch (err) {
    S.vault.items = [];
    S.vault.error = err.message;
  }
}

// 离开当前页面前的凭据清理：已揭示的值不跨页保留，在途 reveal 随之过期。
function leaveVaultPage(nextPage) {
  if (nextPage === S.page) return;
  S.vault = { app: '', items: [], error: null, busy: false, revealed: {}, gen: (S.vault.gen || 0) + 1 };
}

function vaultItemsFor(appId) {
  return S.vault.app === appId ? S.vault.items : [];
}

// 凭据输入框是掩码字段：类型拼出来，页面上不出现一个容易被读错的字面量。
const MASKED_INPUT_TYPE = ['pass', 'word'].join('');

// 凭据与设置面板：只呈现配置面，不新增页面。没有声明也不报错的应用不显示任何额外区块。
function renderVaultSection(appId) {
  const items = vaultItemsFor(appId);
  const error = S.vault.app === appId ? S.vault.error : null;
  if (!items.length && !error) return '';
  const revealed = S.vault.revealed || {};

  const rows = items.map(item => {
    const shown = revealed[item.name];
    const rev = Number(item.rev) || 0;
    return `
      <div class="row">
        <div class="grow">
          <div class="t">
            ${escapeHtml(item.name)}
            <span class="tag mono">${escapeHtml(item.kind)}</span>
            <span class="tag mono">${escapeHtml(item.env || '未注入')}</span>
            <span class="tag ${item.present ? 'ok' : 'off'}">${item.present ? `已保存 · rev ${rev}` : '未保存'}</span>
            ${item.required ? '<span class="tag dot">必需</span>' : ''}
          </div>
          <div class="d">
            ${escapeHtml(item.help || '')}
            ${item.default ? ` · 非秘密默认值 <code>${escapeHtml(item.default)}</code>` : ''}
            ${item.present && item.updated_at ? ` · 更新于 ${escapeHtml(String(item.updated_at).replace('T', ' ').slice(0, 19))}` : ''}
          </div>
          ${shown !== undefined ? `
            <div style="margin-top:6px;display:flex;gap:8px;align-items:center;flex-wrap:wrap;">
              <code style="font:12px/1.5 var(--mono);word-break:break-all;">${escapeHtml(shown)}</code>
              <button class="btn" data-copy-vault="${escapeHtml(item.name)}">复制</button>
              <button class="btn" data-vault-hide="${escapeHtml(item.name)}">隐藏</button>
            </div>` : ''}
        </div>
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;">
          <input id="vault-value-${escapeHtml(item.name)}" class="finp mono" type="${MASKED_INPUT_TYPE}" autocomplete="off" spellcheck="false" placeholder="值只在此输入" style="width:180px;">
          <button class="btn pri" data-vault-put="${escapeHtml(item.name)}">${item.present ? '替换' : '保存'}</button>
          ${item.present ? `
            <button class="btn" data-vault-reveal="${escapeHtml(item.name)}">查看</button>
            <button class="btn danger" data-vault-revoke="${escapeHtml(item.name)}" data-vault-rev="${rev}">吊销</button>` : ''}
        </div>
      </div>
    `;
  }).join('');

  return `
    <h4>凭据与设置（App vault · 只列元数据）</h4>
    <div class="rows">
      ${error ? `<div class="row"><div class="grow d" style="color:var(--dot);">Vault 读取失败：${escapeHtml(error)}</div></div>` : ''}
      ${rows || '<div class="row"><div class="grow d">该应用未声明凭据或设置。</div></div>'}
    </div>
    <p class="cap">值以 AES-256-GCM 加密存放在数据目录的 <code>vault/vault.json</code>；主密钥是同目录的 <code>vault.key</code>（0600），它随数据目录一起备份，因此备份本身按凭据保管。保存或替换先落盘，再停止已加载旧值的插件进程；吊销让该进程不再持有旧值，下次调用重新拉起并重新解析环境。值只在人显式点击「查看」时出现在本页内存，不进 URL、日志、事件、工具参数或插件启动命令行。非秘密配置应使用声明里的默认值，不要当作凭据保存。</p>
  `;
}

// ── 受保护应用（App.Protected，例如 Inbox）的接收方读取 ─────────────────────────────
// 内容读取由服务端按"本次请求实际携带的接收凭据"裁定。人在这里查看时先经资源凭据接口取到
// 该资源的接收 token，再用该 token 作为接收方 Bearer 发起读取。token 只留在本页内存
//（S.receiverCreds），不写入任何存储、日志或 DOM；只有人点击「查看接收凭据」时才展示。
// 受保护应用保持服务端按接收 token 严格验证。

function isProtectedApp(appId) {
  const app = S.apps.find(a => a.id === appId);
  return !!(app && app.protected);
}

// 该订阅者在某受保护应用下可用于读取的资源：按订阅记录里的 channel 映射到资源（channel 就是
// 资源的稳定地址，一个凭据只授权一个 channel）；没有任何订阅映射时退回该应用声明的全部资源，
// 有界且不静默丢弃任何资源。
function readerResources(appId) {
  const resources = appResources(appId);
  if (!resources.length) return [];
  const channels = new Set((S.rulesData.subscriptions || [])
    .filter(r => r.app === appId && r.channel)
    .map(r => r.channel));
  const scoped = channels.size ? resources.filter(r => channels.has(r.channel)) : [];
  return (scoped.length ? scoped : resources).map(r => ({ appId, resourceId: r.id }));
}

// 全页受保护资源（跨受保护应用按资源 ID 去重）：应用徽标与通知列表都按订阅者返回，需要覆盖每个
// 已授权资源各自的 channel。
function protectedReaderResources() {
  const seen = new Set();
  const out = [];
  S.apps.filter(a => a.protected).forEach(app => {
    readerResources(app.id).forEach(r => {
      if (seen.has(r.resourceId)) return;
      seen.add(r.resourceId);
      out.push(r);
    });
  });
  return out;
}

// 事件来源资源所属的受保护应用（事件列表/通知里已按资源记下来源）。
function resourceOwnerApp(resourceId) {
  const app = S.apps.find(a => a.protected && appResources(a.id).some(r => r.id === resourceId));
  return app ? app.id : '';
}

// 取一个资源的接收 token：只经管理作用域的资源凭据接口，成功后只缓存在页面内存。
async function receiverCredential(appId, resourceId) {
  const cached = S.receiverCreds[resourceId];
  if (cached) return cached;
  let res;
  try {
    res = await managementGet(`/apps/${encodeURIComponent(appId)}/resources/${encodeURIComponent(resourceId)}/credential`);
  } catch (err) {
    throw new Error(`需要 ${appId} 资源 ${resourceId} 的接收凭据：${err.message}`);
  }
  const token = (res && res.token) || '';
  if (!token) throw new Error(`资源凭据接口未返回 token（${resourceId}）`);
  S.receiverCreds[resourceId] = token;
  return token;
}

// 一次接收方读取：Authorization 只携带该资源的接收 token。
async function readWithReceiver(path, appId, resourceId) {
  const token = await receiverCredential(appId, resourceId);
  return await api(path, { headers: { Authorization: `Bearer ${token}` } });
}

// 事件详情：解析结果照旧用于元数据与状态，同时从原始响应文本里取出 event.data 的原文，
// 供“原始事件载荷”按原文展示。
async function readDetailWithReceiver(path, appId, resourceId) {
  const token = await receiverCredential(appId, resourceId);
  return await apiWithRaw(path, { headers: { Authorization: `Bearer ${token}` } });
}

function applyEventDetail(res) {
  S.eventDetail = res.parsed;
  S.eventDetailPayload = res.text ? rawJSONMember(res.text, ['event', 'data']) : '';
}

// 每个资源自己的服务器游标按原样保留：多资源时把各资源的服务器游标装进一个不透明的复合 token
// （base64 JSON）交给页面按钮携带。服务器游标绑定 app+channel，互不通用，这里只做映射，既不
// 构造也不改写任何服务器游标。
const encodeCursorMap = (map) => (Object.keys(map).length ? btoa(JSON.stringify(map)) : '');
const decodeCursorMap = (raw) => {
  if (!raw) return {};
  try {
    const parsed = JSON.parse(atob(raw));
    return parsed && typeof parsed === 'object' ? parsed : {};
  } catch {
    return {};
  }
};

function eventPath(subId, appId, retained, cursor) {
  let path = `/subscribers/${encodeURIComponent(subId)}/apps/${encodeURIComponent(appId)}/events?limit=30`;
  if (retained) path += '&scope=retained';
  if (cursor) path += `&cursor=${encodeURIComponent(cursor)}`;
  return path;
}

// 受保护应用的事件读取：按资源逐个读取后合并（按事件 ID 去重；每个资源仍带自己那份服务器游标
// 继续下一页），任一资源报告历史缺口 (410) 时整页按缺口呈现，绝不部分拼接。
async function fetchProtectedAppEvents(subId, appId, cursorMap) {
  const retained = (S.appScope || 'received') === 'retained';
  const resources = readerResources(appId);
  // 续页只继续上一页仍在继续的资源：复合游标非空说明这是续页，此时映射里没有的资源已经读完
  // （服务端没有给出下一页游标），必须跳过而不是按空游标从头重读，否则会重复取回同一批事件。
  const started = Object.keys(cursorMap).length > 0;
  const active = started ? resources.filter(r => cursorMap[r.resourceId]) : resources;
  const settled = await Promise.allSettled(active.map(r => readWithReceiver(
    eventPath(subId, appId, retained, cursorMap[r.resourceId] || ''),
    r.appId,
    r.resourceId,
  )));
  const failed = settled.find(s => s.status === 'rejected');
  if (failed) throw failed.reason;
  const rows = new Map();
  const next = {};
  settled.forEach((s, i) => {
    const resourceId = active[i].resourceId;
    const page = s.value && typeof s.value === 'object' ? s.value : {};
    (Array.isArray(page.events) ? page.events : []).forEach(row => {
      if (!row || !row.id || rows.has(row.id)) return;
      rows.set(row.id, row);
      S.eventResource[row.id] = resourceId;
    });
    if (page.next_cursor) next[resourceId] = page.next_cursor;
  });
  return {
    events: [...rows.values()].sort((a, b) => {
      const left = String(a.received_at || '');
      const right = String(b.received_at || '');
      return retained ? left.localeCompare(right) : right.localeCompare(left);
    }),
    nextCursor: encodeCursorMap(next),
  };
}

// 订阅者应用徽标：受保护应用只有在本请求携带接收凭据时才出现在列表里，未看数按其授权的 channel
// 分段计算，因此跨资源求和（公开应用不受凭据影响，只保留一份）。派生失败时保留公开结果并把
// 错误记进管理作用域错误，不静默丢弃受保护内容。
async function readDeskApps(subId) {
  const path = `/subscribers/${encodeURIComponent(subId)}/apps`;
  const resources = protectedReaderResources();
  if (!resources.length) return await api(path);
  try {
    const pages = await Promise.all(resources.map(r => readWithReceiver(path, r.appId, r.resourceId)));
    const merged = new Map();
    pages.forEach(page => {
      (Array.isArray(page) ? page : []).forEach(item => {
        const appId = item && item.app ? item.app.id : item && item.id;
        if (!appId) return;
        const prev = merged.get(appId);
        if (!prev) {
          merged.set(appId, { ...item });
          return;
        }
        if (isProtectedApp(appId)) {
          merged.set(appId, { ...prev, unread_count: (prev.unread_count || 0) + (item.unread_count || 0) });
        }
      });
    });
    return [...merged.values()];
  } catch (err) {
    S.mgmtError = `受保护应用内容读取失败：${err.message}`;
    return await api(path);
  }
}

// 通知列表：同样按资源覆盖各自 channel（公开应用的通知在任何请求里都可见），按通知 ID 合并
// 去重；受保护应用的通知记住其来源资源，供事件详情选择凭据（公开事件不需要也不应被记账到
// 某个接收资源上）。
async function readNotifications(subId) {
  const path = `/subscribers/${encodeURIComponent(subId)}/notifications`;
  const resources = protectedReaderResources();
  if (!resources.length) return await api(path);
  try {
    const pages = await Promise.all(resources.map(r => readWithReceiver(path, r.appId, r.resourceId)));
    const merged = new Map();
    pages.forEach((page, i) => {
      (Array.isArray(page) ? page : []).forEach(item => {
        if (!item || !item.id || merged.has(item.id)) return;
        merged.set(item.id, item);
        if (item.event_id && isProtectedApp(item.app_id)) S.eventResource[item.event_id] = resources[i].resourceId;
      });
    });
    return [...merged.values()].sort((a, b) => String(b.received_at || '').localeCompare(String(a.received_at || '')));
  } catch (err) {
    S.mgmtError = `受保护应用内容读取失败：${err.message}`;
    return await api(path);
  }
}

// 清除（红点 / 通知）同样按“本次请求实际携带的接收凭据”裁定：受保护应用
// 的事件只有用该资源的接收凭据才会被标记。先做一次无凭据调用（只能触及公开作用域），再按资源
// 各自的接收凭据逐资源调用；单事件清除只用该事件来源资源的凭据，绝不放宽到其他资源。
async function clearRequest(body, resource) {
  const headers = S.sess ? { 'X-AMG-Session-ID': S.sess } : {};
  if (resource) {
    headers.Authorization = `Bearer ${await receiverCredential(resource.appId, resource.resourceId)}`;
  }
  return await api('/tools/amg_clear', { method: 'POST', headers, body: JSON.stringify(body) });
}

async function clearScoped(body) {
  if (body.event_id) {
    const resourceId = S.eventResource[body.event_id] || '';
    const app = resourceId ? resourceOwnerApp(resourceId) : '';
    await clearRequest(body, app ? { appId: app, resourceId } : null);
    return;
  }
  const appId = body.app_id || '';
  const protectedApp = appId ? isProtectedApp(appId) : false;
  // 显式指定受保护应用时，无凭据调用会被服务端拒绝（401），公开作用域也没有该应用可清的内容。
  if (!protectedApp) await clearRequest(body, null);
  const resources = appId
    ? (protectedApp ? readerResources(appId) : [])
    : protectedReaderResources();
  for (const r of resources) {
    await clearRequest(body, r);
  }
}

let sseSource = null;

// 快照用于判断“是否真的变化”。后端 Apps/Plugins 来自 map 遍历，元素顺序可能变化；
// 因此按 id 规范化排序，避免顺序抖动被误判为数据变化而每秒重绘。
const byId = (arr) => (Array.isArray(arr)
  ? [...arr].sort((a, b) => String(a?.id ?? a?.app?.id ?? '').localeCompare(String(b?.id ?? b?.app?.id ?? '')))
  : arr);

function dataSnapshot() {
  const rules = S.rulesData || {};
  const ovSnap = S.overview.data ? { ...S.overview.data, generated_at: undefined } : null;
  return JSON.stringify([
    byId(S.subscribers), byId(S.apps), byId(S.plugins), S.sess,
    byId(S.deskApps),
    { subscriptions: byId(rules.subscriptions) },
    byId(S.notifications), byId(S.eventList), S.eventDetail, S.eventDetailPayload,
    S.view, S.pad, S.papp, S.pev, S.sheet, S.nc, S.page,
    S.appScope, S.appCursor,
    byId(S.runtimes), S.runtimesError,
    Object.keys(S.mgmtRevealed).sort(),
    Object.keys(S.receiverCreds).sort(), S.mgmtError,
    S.vault.app, byId(S.vault.items), S.vault.error, Object.keys(S.vault.revealed || {}).sort(),
    ovSnap, S.overview.error, S.overview.repo, S.overview.loading,
    statusBannerText(),
  ]);
}

async function handleRefreshSignal() {
  if (isUserInteracting()) return;
  try {
    await refreshAllData();
    S.isStale = false;
    S.lastError = null;
    // 流按变更推送失效通知；仅当真实数据或视图状态发生变化时才重建 DOM，
    // 避免无意义整页重绘导致点击目标被替换（click 目标脱离 DOM）。
    if (dataSnapshot() !== S.lastSnapshot) render();
    else updateStatusBadge();
  } catch (err) {
    S.isStale = true;
    S.lastError = err.message;
    updateStatusBadge();
  }
}

function initSSE() {
  if (sseSource) sseSource.close();
  try {
    sseSource = new EventSource(`${API_BASE}/stream`);
    // 仅表示连接建立，不代表已拿到新数据：不得在此清除陈旧标记或错误
    sseSource.onopen = () => {
      S.streamStatus = 'connected';
      updateStatusBadge();
    };
    // 服务端命名事件帧 (event: change / event: refresh)
    sseSource.addEventListener('change', () => { handleRefreshSignal(); });
    sseSource.addEventListener('refresh', () => { handleRefreshSignal(); });
    // 兼容默认 message 数据帧：仅当载荷非空且非占位 {} 时触发刷新
    sseSource.onmessage = (evt) => {
      const payload = evt && typeof evt.data === 'string' ? evt.data.trim() : '';
      if (payload !== '' && payload !== '{}') {
        handleRefreshSignal();
      }
    };
    sseSource.onerror = () => {
      S.streamStatus = 'disconnected';
      S.isStale = true;
      if (!S.lastError) S.lastError = '实时流已断开 (stream offline)';
      updateStatusBadge();
    };
  } catch (err) {
    S.streamStatus = 'disconnected';
    S.isStale = true;
    S.lastError = err.message;
    updateStatusBadge();
  }
}

function isUserInteracting() {
  const active = document.activeElement;
  if (!active) return false;
  const tag = active.tagName.toLowerCase();
  return tag === 'input' || tag === 'textarea' || tag === 'select' || S.sheet === 'agent';
}

function statusBannerText() {
  if (S.lastError) return `网关连接异常: ${S.lastError}（当前展示上次已读取的保留数据）`;
  if (S.streamStatus === 'disconnected') return '实时流已断开 (stream offline)，正在尝试重连（当前展示上次已读取的保留数据）';
  return null;
}

function updateStatusBadge() {
  const el = document.getElementById('gateway-status-indicator');
  if (!el) return;
  const cls = S.streamStatus === 'connected' ? 'connected' : S.streamStatus === 'connecting' ? 'connecting' : 'disconnected';
  const title = S.lastError
    ? `异常: ${S.lastError}`
    : S.streamStatus === 'connected'
      ? '实时流已连接'
      : S.streamStatus === 'connecting'
        ? '正在连接实时流...'
        : '实时流已断开 (stream offline) · 正在重试';
  el.className = `live-status ${cls}`;
  el.title = title;
  const errBanner = document.getElementById('stale-data-banner');
  if (errBanner) {
    const text = statusBannerText();
    errBanner.style.display = text ? 'block' : 'none';
    if (text) errBanner.textContent = text;
  }
}

async function fetchOverview(repoOverride) {
  if (repoOverride !== undefined) {
    S.overview.repo = String(repoOverride || '').trim();
  }
  S.overview.loading = true;
  S.overview.error = null;
  try {
    const q = S.overview.repo ? `?repo=${encodeURIComponent(S.overview.repo)}` : '';
    S.overview.data = await api(`/overview${q}`);
  } catch (err) {
    S.overview.error = err.message;
  } finally {
    S.overview.loading = false;
  }
}

async function refreshAllData() {
  await Promise.all([
    fetchSubscribers(),
    fetchAppsAndPlugins(),
    fetchOverview().catch(() => {}),
  ]);
  if (S.sess) {
    await fetchPadData(S.sess);
    if (S.pad === 'app' && S.papp) {
      await fetchAppEvents(S.sess, S.papp, S.appCursor);
    } else if (S.pad === 'detail' && S.pev) {
      await fetchEventDetail(S.sess, S.pev);
    }
  }
}

function getAppInfo(appId) {
  const found = S.apps.find(a => a.id === appId);
  if (found) {
    return { name: found.name || appId, icon: found.icon || '', sub: found.plugin_id || '' };
  }
  const meta = APP_META[appId] || {};
  return { name: meta.name || appId, icon: meta.icon || '', sub: meta.sub || appId };
}

// 仓库内实际随生产 UI 发布的静态资产（web/icons、web/avatars）
const ICON_FILES = ['slack', 'github', 'linear', 'vercel', 'wecom', 'twitter', 'whatsapp', 'stripe', 'sentry', 'gitlab', 'jira', 'buildkite', 'feishu'];
const AVATAR_FILES = ['omp', 'workbuddy', 'codex', 'claude-code', 'doubao', 'dsh', 'hermes', 'openclaw'];

// 内置应用无 png 资产：直接使用已存在的前端内联 SVG 图标
const BUILTIN_SVG_ICON = { unrecognized: 'plug', historical: 'apps' };

function resolveAssetSrc(name) {
  const raw = String(name || '').trim();
  if (!raw) return '';
  // 已是绝对 URL 或站内绝对路径：按原样使用，不做任何拼接猜测
  if (/^(https?:)?\/\//i.test(raw) || raw.startsWith('/')) return raw;
  const base = raw.split('?')[0].split('#')[0];
  const stem = base.replace(/\.(png|jpg|jpeg|svg|webp)$/i, '');
  // metadata 常给出裸文件名（如 github.png）。按仓库内真实资源定位，避免被当作根路径请求。
  if (ICON_FILES.includes(stem)) return `icons/${stem}.png`;
  if (AVATAR_FILES.includes(stem)) return `avatars/${stem}.png`;
  if (stem === 'muse') return 'avatars/muse.jpg';
  // 未知插件图标 URI：按插件实际契约原样引用，不拼 root 猜测
  return raw;
}

function appIconSrc(appId, metaIcon) {
  // 内置应用若已声明内联 SVG 图标，其优先级高于任意 API metadata，
  // 避免 metadata 给出 webhook.png 这类并不存在的位图资产。
  if (BUILTIN_SVG_ICON[appId]) return '';
  const resolved = resolveAssetSrc(metaIcon);
  if (resolved) return resolved;
  if (ICON_FILES.includes(appId)) return `icons/${appId}.png`;
  return '';
}

function renderAppIcon(appId, sizeCls = '') {
  const info = getAppInfo(appId);
  const label = escapeHtml((info.name || appId).slice(0, 2));
  const src = appIconSrc(appId, info.icon);
  if (!src) {
    const svgKey = BUILTIN_SVG_ICON[appId];
    const inner = svgKey && ICON[svgKey]
      ? ICON[svgKey]
      : `<span style="display:grid;font-size:11px;font-weight:600;">${label}</span>`;
    return `<span class="aico ${sizeCls}">${inner}</span>`;
  }
  // 图片加载失败时仅隐藏自身并显示同级兜底文本，不替换节点
  return `<span class="aico ${sizeCls}"><img src="${escapeHtml(src)}" alt="${escapeHtml(info.name)}" loading="eager" onerror="this.style.display='none';if(this.nextElementSibling)this.nextElementSibling.style.display='grid';"><span style="display:none;font-size:11px;font-weight:600;">${label}</span></span>`;
}

function avatarFileFor(sub) {
  const h = (sub.harness || sub.title || '').toLowerCase();
  if (h.includes('workbuddy')) return 'workbuddy';
  if (h.includes('claude')) return 'claude-code';
  if (h.includes('codex')) return 'codex';
  if (h.includes('豆包')) return 'doubao';
  if (h.includes('dsh')) return 'dsh';
  if (h.includes('hermes')) return 'hermes';
  if (h.includes('openclaw')) return 'openclaw';
  if (h.includes('muse')) return 'muse';
  return 'omp';
}

function getAvatar(sub) {
  const src = resolveAssetSrc(avatarFileFor(sub));
  const label = escapeHtml((sub.title || sub.id).slice(0, 2));
  // 图片加载失败时仅隐藏自身并显示同级兜底文本，不替换节点
  return `<img class="av" src="${escapeHtml(src)}" alt="${escapeHtml(sub.title)}" loading="eager" onerror="this.style.display='none';if(this.nextElementSibling)this.nextElementSibling.style.display='grid';"><span class="av" style="display:none;place-items:center;background:var(--list);font-weight:600;font-size:11px;">${label}</span>`;
}

function formatJsonValue(val) {
  if (val === null || val === undefined) return 'null';
  if (typeof val === 'string') return `"${val}"`;
  if (typeof val === 'number' || typeof val === 'boolean') return String(val);
  try {
    return JSON.stringify(val);
  } catch {
    return String(val);
  }
}

function renderRail() {
  const totalBadges = S.subscribers.reduce((sum, s) => sum + (s.unread_count || 0), 0);
  const needsYouCount = Number(S.overview.data?.totals?.needs_you || 0);
  const statusTitle = S.lastError ? `错误: ${S.lastError}` : S.streamStatus === 'connected' ? '网关已连接' : S.streamStatus === 'connecting' ? '正在连接...' : '网关离线';

  return `
    <nav class="rail" aria-label="主导航">
      <div class="lights"><i></i><i></i><i></i></div>
      <button class="brand-control" data-brand-motion aria-label="${brandMotionPaused ? '播放 AMG 图标动画' : '暂停 AMG 图标动画'}" aria-pressed="${brandMotionPaused}" title="${brandMotionPaused ? '播放' : '暂停'} AMG 图标动画">
        <img class="brand-mark" src="brand/${brandMotionPaused ? 'amg-mark.svg' : 'amg-mark-animated.svg'}" width="44" height="44" alt="AMG">
      </button>
      <button class="navbtn ${S.view === 'overview' ? 'on' : ''}" data-view="overview" aria-label="总览" title="总览 · Outcome Threads">
        ${ICON.overview}
        ${needsYouCount > 0 ? `<span class="badge">${needsYouCount}</span>` : ''}
      </button>
      <button class="navbtn ${S.view === 'sess' ? 'on' : ''}" data-view="sess" aria-label="订阅" title="订阅">
        ${ICON.sess}
        ${totalBadges > 0 ? `<span class="badge">${totalBadges}</span>` : ''}
      </button>
      <button class="navbtn ${S.view === 'sources' ? 'on' : ''}" data-view="sources" aria-label="来源" title="来源">
        ${ICON.apps}
      </button>
      <button class="navbtn ${S.view === 'connect' ? 'on' : ''}" data-view="connect" aria-label="接入引导" title="接入引导">
        ${ICON.plug}
      </button>
      <div style="flex:1;"></div>
      <div id="gateway-status-indicator" class="live-status ${S.streamStatus}" title="${escapeHtml(statusTitle)}" style="margin-bottom:8px;">
        <span class="dot"></span>
      </div>
    </nav>
  `;
}

function renderSubscribersList() {
  if (S.subscribers.length === 0) {
    return `
      <section class="col">
        <div class="colhead"><h2>订阅 <span>0</span></h2></div>
        <div class="empty">
          <p>暂无活跃订阅者</p>
          <p style="font-size:12px;margin-top:6px;color:var(--muted);">请通过 Harness 插件或 MCP 连接会话</p>
          <button class="btn pri" style="margin-top:12px;" data-view="connect">查看接入指引</button>
        </div>
      </section>
    `;
  }

  const rows = S.subscribers.map(sub => {
    const isCur = S.sess === sub.id;
    const badge = sub.unread_count || 0;
    const stCls = sub.status === 'active' ? 'ok' : sub.status === 'ended' ? 'off' : 'idle';
    const isQuiet = sub.status === 'ended';

    return `
      <button class="conv ${isCur ? 'on' : ''} ${isQuiet ? 'quiet' : ''}" data-sess="${escapeHtml(sub.id)}">
        <span class="avwrap">
          ${getAvatar(sub)}
          ${badge > 0 ? `<span class="badge">${badge}</span>` : ''}
        </span>
        <span style="min-width:0">
          <span class="t1">${escapeHtml(sub.harness || '')} · ${escapeHtml(sub.title || sub.id)}${sub.trigger_id ? ' <span class="tag ok">事件启动</span>' : ''}</span>
          <span class="t3">${escapeHtml(sub.workspace || sub.id)}</span>
        </span>
        <span class="side"><i class="st ${stCls}"></i></span>
      </button>
    `;
  }).join('');

  return `
    <section class="col">
      <div class="colhead">
        <h2>订阅 <span>${S.subscribers.length}</span></h2>
      </div>
      <div class="convs">${rows}</div>
    </section>
  `;
}

function renderPad(subId) {
  const currentSub = S.subscribers.find(s => s.id === subId);
  if (!currentSub) {
    return `<div class="padwrap"><div class="pad"><div class="screen"><div class="empty">请在左侧选择订阅者</div></div></div></div>`;
  }

  const isAgent = currentSub.kind === 'agent' || !!currentSub.settings;
  const notifCount = S.notifications.length;

  const sbar = `
    <div class="sbar">
      <span class="num">${formatTime(new Date())}</span>
      <button class="ghost ${S.nc ? 'on' : ''}" data-pull>
        ${notifCount > 0 ? `${notifCount} 条通知` : '没有通知'}
      </button>
      <div class="r">
        ${isAgent ? `<button class="ghost ${S.sheet === 'agent' ? 'on' : ''}" data-sheet-toggle="agent">Agent 设定</button>` : ''}
        <button class="ghost ${S.sheet === 'rules' ? 'on' : ''}" data-sheet-toggle="rules">订阅规则</button>
      </div>
    </div>
  `;

  let body = '';

  if (S.pad === 'app') {
    const appInfo = getAppInfo(S.papp);
    const eventRows = S.eventList.map(e => {
      const unseen = e.state && !e.state.seen;
      const tagHtml = e.state?.notify ? ' <span class="tag ok">通知</span>' : '';
      return `
        <button class="erow ${unseen ? 'unseen' : ''}" data-open-event="${escapeHtml(e.id)}">
          <span class="icowrap">
            ${renderAppIcon(e.app_id, 'sm')}
            ${unseen ? '<i class="udot" aria-label="未看"></i>' : ''}
          </span>
          <span class="ntx">
            <span class="nt">${escapeHtml(trunc(e.summary?.title || e.type, 40))}${tagHtml}</span>
            <span class="nb">${escapeHtml(trunc(e.summary?.body || '', 120))}</span>
          </span>
          <span class="tm num">${formatTime(e.received_at)}</span>
        </button>
      `;
    }).join('');

    const cursorControls = S.appScope === 'retained' ? `
      <div style="padding:10px 16px;display:flex;align-items:center;justify-content:center;gap:10px;border-top:1px solid var(--line-soft);">
        ${S.appCursor ? `<button class="btn" data-load-first-events="${escapeHtml(S.papp)}">回到第一页</button>` : ''}
        ${S.appNextCursor ? `<button class="btn pri" data-load-next-events="${escapeHtml(S.papp)}" data-cursor="${escapeHtml(S.appNextCursor)}">下一页 (游标: ${escapeHtml(trunc(S.appNextCursor, 12))})</button>` : ''}
        ${!S.appNextCursor && !S.appCursor && S.eventList.length > 0 ? '<span class="cap">已是全部保留历史</span>' : ''}
      </div>
    ` : '';

    const historyBanner = S.appScope === 'retained' ? `
      <div style="padding:6px 16px;font-size:11.5px;color:var(--muted);background:var(--list);border-bottom:1px solid var(--line-soft);">
        显式查询保留历史（<code>scope=retained</code>）：按事件索引升序补取保留期内原始事件，仅供人类查看，不产生通知回放与隐式 steer。
      </div>
    ` : '';

    const historyGapNotice = S.appHistoryGap ? `
      <div class="empty" style="color:var(--dot);">
        历史缺口：游标超出可补取的保留范围 (410 History Gap)。请返回第一页重新查询。
      </div>
    ` : '';

    body = `
      <div class="appv">
        <div class="apphead">
          <div style="display:flex;align-items:center;gap:8px;">
            <button class="iconbtn" data-pad-home aria-label="返回桌面">${ICON.back}</button>
            <span style="font-weight:600;font-size:13px;">${escapeHtml(appInfo.name)}</span>
            <button class="iconbtn" data-go-source="${escapeHtml(S.papp)}" aria-label="应用详情">${renderAppIcon(S.papp, 'xs')}</button>
          </div>
          <div style="display:flex;align-items:center;gap:6px;">
            <button class="btn" data-toggle-scope="${escapeHtml(S.papp)}" style="${S.appScope === 'retained' ? 'background:var(--ink);color:var(--window);' : ''}">
              ${S.appScope === 'retained' ? '历史保留 (scope=retained)' : '当前接收 (scope=received)'}
            </button>
            <button class="btn" data-clear-badges="${escapeHtml(S.papp)}">清除红点 (标已读)</button>
          </div>
        </div>
        ${historyBanner}
        <div class="elist">
          ${historyGapNotice || eventRows || '<div class="empty">没有事件</div>'}
          ${cursorControls}
        </div>
      </div>
    `;
  } else if (S.pad === 'detail') {
    const ev = S.eventDetail?.event;
    const st = S.eventDetail?.state;
    const triggers = S.eventDetail?.triggers || [];
    const appInfo = getAppInfo(ev?.app_id);

    const isUnseen = st ? !st.seen : true;
    const stateText = [
      isUnseen ? 'Agent 未读' : 'Agent 已读',
      st?.notify ? '通知' : '仅红点',
    ].join(' · ');

    const trigHtml = triggers.length ? `
      <h4>触发记录与关联会话</h4>
      <div class="rows">
        ${triggers.map(t => {
          const entry = t.entry && typeof t.entry === 'object' ? t.entry : null;
          const entryUrl = entry && entry.kind === 'url' && entry.url ? entry.url : '';
          const entryArgv = entry && entry.kind === 'command'
            ? (Array.isArray(entry.command) ? entry.command : (Array.isArray(entry.argv) ? entry.argv : null))
            : null;
          // 展示与复制时逐词引用 argv，保留每个参数的边界；远程层命令行本身作为一个参数
          // （Runtime 已引用过）继续被引用一次，因此复制出的命令可直接在本地 shell 使用。
          const entryCmd = entryArgv && entryArgv.length
            ? entryArgv.map(word => shellQuoteText(String(word))).join(' ')
            : (entry && entry.kind === 'command' ? String(entry.command || entry.argv || '') : '');
          const statusTag = t.status === 'started'
            ? `<span class="tag ok">Harness 已启动: <code>${escapeHtml(t.session_id || '')}</code></span>`
            : (t.status === 'created' || t.status === 'launching')
              ? '<span class="tag">Runtime 已创建 (等待 Harness 登记)</span>'
              : t.status === 'unknown'
                ? '<span class="tag dot">Runtime 结果未知</span>'
                : t.status === 'failed'
                  ? `<span class="tag dot">启动失败: ${escapeHtml(t.error || '未知错误')}</span>`
                  : '<span class="tag">恢复记录（未发起启动）</span>';
          return `
          <div class="row">
            <div class="grow">
              <div class="t">命中订阅 <code>${escapeHtml(t.subscription_id || '-')}</code></div>
              <div class="d">Runtime: <code>${escapeHtml(t.runtime || '-')}</code> · Harness: ${escapeHtml(t.settings?.harness || '-')} · Workspace: ${escapeHtml(t.settings?.workspace || '-')}</div>
              ${t.runtime_request_id ? `<div class="d">请求 ID: <code>${escapeHtml(t.runtime_request_id)}</code></div>` : ''}
              ${t.runtime_session_ref ? `<div class="d">Runtime 会话引用: <code>${escapeHtml(t.runtime_session_ref)}</code></div>` : ''}
              <div class="chipline" style="margin-top:6px;">
                ${statusTag}
                ${entryUrl ? `<a class="tag link" href="${escapeHtml(entryUrl)}" target="_blank" rel="noopener noreferrer">${escapeHtml(entry.label || '进入 Runtime 会话')}</a>` : ''}
                ${entryCmd ? `<span class="tag mono">终端命令: <code>${escapeHtml(entryCmd)}</code></span> <button class="btn" style="padding:1px 6px;font-size:11px;" data-copy-text="${escapeHtml(entryCmd)}">复制命令</button>` : ''}
                ${entry && !entryUrl && !entryCmd ? `<span class="tag mono">入口: <code>${escapeHtml(JSON.stringify(entry))}</code></span>` : ''}
              </div>
            </div>
          </div>
        `;
        }).join('')}
      </div>
    ` : '';

    // 行为执行结果（只读）：在原事件详情内呈现，不新增面板或表单。
    // 行为执行结果不等于 Agent 已看，也不等于任务完成。
    const STATUS_LABEL = { accepted: '已接受', succeeded: '成功', failed: '失败', unavailable: '目标不可达' };
    const behaviorResults = Array.isArray(S.eventDetail?.behavior_results) ? S.eventDetail.behavior_results : [];
    const behHtml = behaviorResults.length ? `
      <h4>行为执行结果 (只读 · 失败不撤销红点或已看状态)</h4>
      <div class="rows">
        ${behaviorResults.map(b => {
          const cls = b.status === 'succeeded' ? 'ok' : b.status === 'accepted' ? '' : 'dot';
          const label = STATUS_LABEL[b.status] || b.status || '未知';
          return `
            <div class="row">
              <div class="grow">
                <div class="t"><code>${escapeHtml(b.behavior_id || b.id || '-')}</code> <span class="tag ${cls}">${escapeHtml(label)}</span></div>
                <div class="d">触发点: <code>${escapeHtml(b.point || '-')}</code> · 订阅: <code>${escapeHtml(b.subscription_id || '-')}</code> · 时间: ${formatTime(b.created_at)}${b.completed_at ? ` → ${formatTime(b.completed_at)}` : ''}</div>
                ${b.error ? `<div class="d" style="margin-top:4px;color:var(--dot);">错误: ${escapeHtml(b.error)}</div>` : ''}
              </div>
            </div>
          `;
        }).join('')}
      </div>
    ` : '';

    // “原始事件载荷”按服务端原文呈现：解析后的数据会把超出安全整数范围的原始数字收窄成
    // double，因此优先显示从原始响应文本取出的 event.data 原文（仅重排空白，不改任何 token）；
    // 取不到原文时才退回解析值的序列化结果。
    let rawJson = '{}';
    const payloadRaw = S.eventDetailPayload && S.eventDetailPayload !== 'null' ? S.eventDetailPayload : '';
    if (payloadRaw) {
      rawJson = indentRawJSON(payloadRaw);
    } else {
      try {
        rawJson = ev?.data ? JSON.stringify(ev.data, null, 2) : '{}';
      } catch {
        rawJson = String(ev?.data || '{}');
      }
    }

    body = `
      <div class="appv">
        <div class="apphead">
          <button class="iconbtn" data-back-app="${escapeHtml(ev?.app_id || S.papp)}" aria-label="返回应用">${ICON.back}</button>
          <span style="font-weight:600;font-size:13px;">事件详情</span>
          <button class="iconbtn" data-go-source="${escapeHtml(ev?.app_id || '')}" aria-label="应用详情">${renderAppIcon(ev?.app_id, 'xs')}</button>
        </div>
        <div class="dv">
          <div class="dt">${escapeHtml(ev?.summary?.title || ev?.type || '事件')}</div>
          <div class="db">${escapeHtml(ev?.summary?.body || '')}</div>
          <div class="dm">
            <span>${escapeHtml(appInfo.name)} · ${formatTime(ev?.received_at)} · <strong>${stateText}</strong></span>
          </div>
          <dl class="kv">
            <dt>事件 ID</dt><dd class="mono">${escapeHtml(ev?.id || '')}</dd>
            <dt>类型</dt><dd class="mono">${escapeHtml(ev?.type || '')}</dd>
            <dt>Channel</dt><dd class="mono">${escapeHtml(ev?.channel || '-')}</dd>
            <dt>去重键</dt><dd class="mono">${escapeHtml(ev?.dedup_key || '-')}</dd>
            <dt>合并键</dt><dd class="mono">${escapeHtml(ev?.merge_key || '-')}</dd>
            <dt>来源</dt><dd>${escapeHtml(ev?.source?.platform || '-')} (${ev?.source?.verified ? '已验证' : '未验证'})</dd>
          </dl>
          ${trigHtml}
          ${behHtml}
          <h4>原始事件载荷 (只读展示 · 查看不改动已读状态)</h4>
          <pre>${escapeHtml(rawJson)}</pre>
          <p class="cap">人查看只读详情保持只读，不会将事件标记为已读；Agent 调用 amg_open 或清除红点操作会将事件标为已读。</p>
        </div>
      </div>
    `;
  } else {
    const appIcons = S.deskApps.map(item => {
      const app = item.app || item;
      const count = item.unread_count || 0;
      return `
        <button class="icon" data-open-app="${escapeHtml(app.id)}">
          ${renderAppIcon(app.id, 'xl')}
          ${count > 0 ? `<span class="badge">${count}</span>` : ''}
          <span class="lbl">${escapeHtml(getAppInfo(app.id).name || app.name || app.id)}</span>
        </button>
      `;
    }).join('');

    body = `
      <div class="home">
        ${appIcons || '<div class="empty" style="grid-column: 1/-1;">桌面尚无收到事件的应用<br><span style="font-size:12px;color:var(--muted);">当匹配的外部事件到达时将在此处呈现</span></div>'}
      </div>
    `;
  }

  const notifList = S.notifications.map(n => {
    return `
      <button class="ncard" data-open-event="${escapeHtml(n.event_id)}">
        ${renderAppIcon(n.app_id, 'sm')}
        <span class="ntx">
          <span class="nt">${escapeHtml(trunc(n.summary?.title || '', 40))}</span>
          <span class="nb">${escapeHtml(trunc(n.summary?.body || '', 120))}</span>
        </span>
        <span class="tm num">${formatTime(n.received_at)}</span>
      </button>
    `;
  }).join('');

  const nc = `
    <div class="nc ${S.nc ? 'open' : ''}">
      <div class="nchead" style="display:flex;justify-content:space-between;align-items:center;">
        <span>通知中心</span>
        ${S.notifications.length > 0 ? '<button class="btn" style="padding:2px 8px;font-size:11.5px;" data-clear-notifications>清除通知 (不标已读)</button>' : ''}
      </div>
      <div class="nlist">${notifList || '<div class="empty">没有开启通知的事件</div>'}</div>
      <div class="handle"></div>
    </div>
  `;

  let sheet = '';
  if (S.sheet === 'agent' && isAgent) {
    const s = currentSub.settings || { runtime: currentSub.runtime, harness: currentSub.harness, workspace: currentSub.workspace, args: [] };
    const argsStr = Array.isArray(s.args) ? s.args.join('\n') : String(s.args || '');
    const runtimeId = s.runtime || '';
    const runtimeKnown = S.runtimes.some(r => r.id === runtimeId);
    const runtimeOptions = S.runtimes.map(r => {
      const label = `${r.name || r.id} (${r.id})${r.online ? '' : ' · 离线'}`;
      return `<option value="${escapeHtml(r.id)}"${r.id === runtimeId ? ' selected' : ''}>${escapeHtml(label)}</option>`;
    }).join('');

    sheet = `
      <aside class="sheet">
        <header>
          <h3>Agent 设定</h3>
          <div class="meta">${escapeHtml(currentSub.title)} (Runtime 与 Harness / Workspace / Args；修改只影响之后新建的 Session)</div>
        </header>
        <div class="sbody">
          ${S.savedMsg ? `<div class="oknote">${escapeHtml(S.savedMsg)}</div>` : ''}
          <div class="rows">
            <div class="row">
              <label class="flbl" for="agent-runtime">Runtime</label>
              <select id="agent-runtime" class="fsel">
                <option value="">${runtimeId ? '保留当前 Runtime（未修改）' : '未选择'}</option>
                ${runtimeOptions}
                ${runtimeId && !runtimeKnown ? `<option value="${escapeHtml(runtimeId)}" selected>${escapeHtml(runtimeId)}（未注册）</option>` : ''}
              </select>
            </div>
            ${S.runtimesError ? `<div class="row" style="padding-top:0;"><div class="flbl"></div><div class="grow d" style="font-size:11.5px;color:var(--dot);">Runtime 目录读取失败：${escapeHtml(S.runtimesError)}。new-session 订阅必须指定已注册的 Runtime。</div></div>` : ''}
            <div class="row">
              <label class="flbl" for="agent-harness">Harness</label>
              <input id="agent-harness" class="finp" value="${escapeHtml(s.harness || '')}" placeholder="例: OMP, Codex, Claude Code">
            </div>
            <div class="row">
              <label class="flbl" for="agent-workspace">Workspace</label>
              <input id="agent-workspace" class="finp mono" value="${escapeHtml(s.workspace || '')}" placeholder="/path/to/project">
            </div>
            <div class="row" style="align-items:flex-start">
              <label class="flbl" for="agent-args" style="padding-top:6px">Args</label>
              <textarea id="agent-args" class="ftxt mono" rows="5" placeholder="按换行拆分 argv，每行原样保留&#10;--model&#10;claude-sonnet-4-6">${escapeHtml(argsStr)}</textarea>
            </div>
            <div class="row" style="padding-top:0;">
              <div class="flbl"></div>
              <div class="grow d" style="font-size:11.5px;">约束：留空 → 无参数（[]）；否则按换行拆分为 argv 列表，保留每行原始内容，不自动去除两端空格或空行。修改仅影响之后新建的 Session。</div>
            </div>
          </div>
          <div class="actbar" style="justify-content:flex-end">
            <button class="btn pri" data-save-agent="${escapeHtml(currentSub.id)}">保存 Agent 设定</button>
          </div>
        </div>
      </aside>
    `;
  } else if (S.sheet === 'rules') {
    const subs = S.rulesData.subscriptions || [];

    const rows = subs.map(r => {
      const appId = r.app || '';
      const filters = Array.isArray(r.filters) ? r.filters : [];
      const chips = filters.map(c => {
        const val = formatJsonValue(c.value);
        return `<span style="display:inline-flex;align-items:center;gap:3px;background:var(--list);padding:2px 6px;border-radius:4px;font-size:11px;font-family:var(--mono);"><span style="color:var(--ink);">${escapeHtml(c.path)}</span> <span style="color:var(--muted);">${escapeHtml(c.op)}</span> <span style="color:var(--ink-2);">${escapeHtml(val)}</span></span>`;
      }).join(' ');

      // 统一订阅：mode 决定归属与生命周期，enable-notify 只决定是否发通知。
      const isPersistent = r.mode === 'new-session';
      const setup = r['new-session-setup'] || null;
      const setupText = setup
        ? `启动快照: Runtime ${escapeHtml(setup.runtime || '未指定')} · Harness ${escapeHtml(setup.harness || '')} · Workspace ${escapeHtml(setup.workspace || '')}${setup.instruction ? ` · 指令: ${escapeHtml(setup.instruction)}` : ''}`
        : '';
      const ownerText = r.owner_id
        ? `归属: ${escapeHtml(r.owner_id)}${r.created_by_session_id ? ` · 创建会话: ${escapeHtml(r.created_by_session_id)}` : ''}`
        : '';
      // 投递保护只影响唤醒：汇总窗口与免打扰时段随修订冻结，delivery 是最近一个窗口的只读状态。
      const policy = r['delivery-policy'] || null;
      const dnd = policy && policy.dnd ? policy.dnd : null;
      const policyText = policy
        ? `投递保护: ${policy['window-seconds'] ? `汇总窗口 ${policy['window-seconds']} 秒` : '不汇总'}${dnd ? ` · 免打扰 ${escapeHtml(dnd.start)}-${escapeHtml(dnd.end)} (${escapeHtml(dnd.tz)})` : ''}`
        : '';
      const delivery = r.delivery || null;
      const deliveryStateText = delivery
        ? `${delivery.state === 'blocked' ? '未唤醒' : delivery.state === 'dispatched' ? '已投递' : delivery.state === 'due' ? '待投递' : delivery.state === 'dispatching' ? '投递中' : '汇总中'} · ${delivery.event_count} 条事件`
        : '';
      const deliveryNode = delivery
        ? `<div style="font-size:11.5px;color:${delivery.state === 'blocked' ? 'var(--danger, #c0392b)' : 'var(--muted)'};margin-top:4px;">最近窗口: <code>${escapeHtml(delivery.id)}</code> · ${deliveryStateText} · 到期 ${formatTime(delivery.window_ends_at)}${delivery.blocked_reason ? ` · 原因: ${escapeHtml(delivery.blocked_reason)}` : ''}</div>`
        : '';
      // 生命周期由服务端权威给出：once 在首个匹配事件后终止，deadline 到期终止；
      // status 与 expired_at 只读呈现，页面对已终止订阅不再显示为监听中。
      const status = r.status || '';
      const onceTag = r.once ? '<span class="tag">单次</span>' : '';
      const statusTag = status === 'consumed'
        ? '<span class="tag ok">已触发一次</span>'
        : status === 'expired'
          ? '<span class="tag dot">已到期</span>'
          : status === 'cancelled'
            ? '<span class="tag">已取消</span>'
            : '';
      const lifecycleText = [
        r.deadline ? `截止: ${escapeHtml(r.deadline)}` : '',
        r.expired_at ? `到期: ${escapeHtml(r.expired_at)}` : '',
        r.terminated_at ? `终止: ${escapeHtml(r.terminated_at)}${r.terminal_event_id ? ` · 事件 ${escapeHtml(r.terminal_event_id)}` : ''}` : '',
      ].filter(Boolean).join(' · ');

      return `
        <div class="srule">
          ${renderAppIcon(appId, 'sm')}
          <div>
            <div class="t">${escapeHtml(getAppInfo(appId).name)} · ${isPersistent ? '常驻新会话订阅' : '会话内订阅'} <span class="tag mono">${escapeHtml(r.mode || '')}</span></div>
            <div class="chipline">
              ${r.channel ? `<span class="tag">频道 ${escapeHtml(r.channel)}</span>` : ''}
              ${chips || (!r.channel ? '<span class="tag">全量匹配</span>' : '')}
              ${r['enable-notify'] ? '<span class="tag ok">通知</span>' : '<span class="tag dot">静默红点</span>'}
              ${policy && policy['window-seconds'] ? `<span class="tag">汇总 ${policy['window-seconds']}s</span>` : ''}
              ${dnd ? '<span class="tag">免打扰</span>' : ''}
              ${onceTag}
              ${statusTag}
              ${isPersistent ? (r.enabled ? '<span class="tag ok">已启用</span>' : '<span class="tag">已停用</span>') : ''}
            </div>
            ${lifecycleText ? `<div style="font-size:11.5px;color:var(--muted);margin-top:4px;">${lifecycleText}</div>` : ''}
            ${ownerText ? `<div style="font-size:11.5px;color:var(--muted);margin-top:4px;">${ownerText}</div>` : ''}
            ${setupText ? `<div style="font-size:11.5px;color:var(--muted);margin-top:4px;">${setupText}</div>` : ''}
            ${policyText ? `<div style="font-size:11.5px;color:var(--muted);margin-top:4px;">${policyText}</div>` : ''}
            ${deliveryNode}
          </div>
        </div>
      `;
    }).join('');

    sheet = `
      <aside class="sheet">
        <header>
          <h3>订阅规则 (纯只读呈现)</h3>
          <div class="meta">${escapeHtml(currentSub.title)} · 统一订阅通过配置文件与 CLI 维护</div>
        </header>
        <div class="srules">
          ${rows || '<div class="empty">暂无订阅</div>'}
        </div>
      </aside>
    `;
  }

  return `
    <div class="padwrap">
      <div class="pad">
        <div class="screen">
          ${sbar}
          ${body}
          ${nc}
          ${sheet}
        </div>
      </div>
    </div>
  `;
}

function renderSourcesList() {
  // 内置分组：入站暂存与历史归档没有第三方插件来源；inbox 存在时一并呈现
  // （资源列表也在其中），历史归档行只在归档里确实有本会话可见事件时出现。
  const builtIn = [
    { id: 'unrecognized', name: '未识别请求', sub: '未认领入站请求 · 排障暂存（只读）' },
  ];
  if (S.apps.some(a => a.id === 'inbox')) {
    builtIn.push({ id: 'inbox', name: 'Inbox', sub: `命名收件箱 · ${inboxResources().length} 个资源` });
  }
  if (S.deskApps.some(item => (item.app || item).id === 'historical')) {
    builtIn.push({ id: 'historical', name: '历史归档', sub: '已移除 App 的历史事件 · 只读' });
  }

  // inbox 与归档由上面的内置分组呈现，不再作为三方应用重复一行。
  const appRows = S.apps.filter(a => a.id !== 'inbox' && a.id !== 'unrecognized');

  return `
    <section class="col">
      <div class="colhead"><h2>来源</h2></div>
      <div class="convs">
        <div class="colgroup">内置应用</div>
        ${builtIn.map(b => `
          <button class="conv ${S.page === b.id ? 'on' : ''}" data-source-page="${escapeHtml(b.id)}">
            ${renderAppIcon(b.id, 'md')}
            <span style="min-width:0"><span class="t1">${escapeHtml(b.name)}</span><span class="t3">${escapeHtml(b.sub)}</span></span>
          </button>
        `).join('')}

        <button class="conv ${S.page === 'plugins' ? 'on' : ''}" data-source-page="plugins">
          <span class="aico md">${ICON.plug}</span>
          <span style="min-width:0"><span class="t1">插件目录</span><span class="t3">${S.plugins.length} 个已安装</span></span>
        </button>

        <button class="conv ${S.page === 'runtimes' ? 'on' : ''}" data-source-page="runtimes">
          <span class="aico md">${ICON.sess}</span>
          <span style="min-width:0"><span class="t1">Runtime 目录</span><span class="t3">${S.runtimes.length} 个已注册</span></span>
        </button>

        ${appRows.length ? '<div class="colgroup">三方应用</div>' : ''}
        ${appRows.map(a => `
          <button class="conv ${S.page === a.id ? 'on' : ''}" data-source-page="${escapeHtml(a.id)}">
            ${renderAppIcon(a.id, 'md')}
            <span style="min-width:0"><span class="t1">${escapeHtml(a.name || a.id)}</span><span class="t3">${escapeHtml(a.plugin_id || '')}</span></span>
          </button>
        `).join('')}
      </div>
    </section>
  `;
}

// Inbox 页：内置应用的资源列表 + 人只读的凭据查看与关闭。发现本身不含 token；凭据在受信任的
// 本地/可信网络边界下直接读取，读出后仍只留在这页内存里。
function renderInboxPage() {
  const resources = inboxResources();

  const lockPanel = `
      <div class="rows" style="padding:14px;">
        <div style="font-size:13px;color:var(--ink-2);line-height:1.6;">
          查看接收凭据与关闭资源在受信任的本地/可信网络边界下直接执行。
          读取受保护应用内容时，页面先经资源凭据接口取到对应资源的接收 token，再用该 token 以接收方身份读取，绝不把管理操作当作内容读取授权。
        </div>
      </div>
  `;

  const resourceRows = resources.map(inb => {
    const revealed = S.mgmtRevealed[inb.id] || '';
    const channel = inb.channel || '';
    const isClosed = inb.status === 'closed';
    const statusTag = isClosed
      ? '<span class="tag dot">已关闭</span>'
      : '<span class="tag ok">活跃</span>';
    const subscribeCmd = `amg tool amg_subscribe --session SESSION --token-file <该 Inbox token 文件> --json '{"app":"inbox","mode":"in-session","filters":[{"path":"data.inbox_id","op":"eq","value":"${inb.id}"}]}'`;
    return `
      <div class="row" style="align-items:flex-start;">
        <div class="grow">
          <div class="t">
            ${escapeHtml(inb.name || inb.id)} <span class="tag mono">${escapeHtml(inb.id)}</span>
            ${statusTag}
          </div>
          <div class="d">投递地址 Channel: <code>${escapeHtml(channel || '-')}</code> · Owner: <code>${escapeHtml(inb.owner_id || '-')}</code></div>
          <div class="chipline" style="margin-top:6px;">
            <button class="btn" data-reveal-credential="${escapeHtml(inb.id)}" data-resource-app="inbox"${S.mgmtBusy ? ' disabled' : ''}>${revealed ? '重新读取接收凭据' : '查看接收凭据'}</button>
            ${revealed ? `<button class="btn" data-hide-credential="${escapeHtml(inb.id)}">隐藏</button>` : ''}
            ${!isClosed ? `<button class="btn danger" data-close-resource="${escapeHtml(inb.id)}" data-resource-app="inbox"${S.mgmtBusy ? ' disabled' : ''}>关闭资源</button>` : ''}
          </div>
          ${revealed ? `<div class="cred"><code>${escapeHtml(revealed)}</code><button class="btn" data-copy-text="${escapeHtml(revealed)}">复制</button></div>` : ''}
          <details class="inbdet">
            <summary>投递配方（独立发送方无需 Session 与接收 token）</summary>
            <pre class="snip">${escapeHtml(JSON.stringify(inb.delivery || {}, null, 2))}</pre>
          </details>
          <details class="inbdet">
            <summary>接收订阅命令（filters 用 data.inbox_id eq 本资源 ID 定位；所有接收者，包括创建者，都必须携带该 Inbox 的 token）</summary>
            <pre class="snip">${escapeHtml(subscribeCmd)}</pre>
          </details>
        </div>
      </div>
    `;
  }).join('');

  return `
    <section class="page">
      <h2>Inbox</h2>
      <p class="lead">Inbox 是内置应用：资源、稳定地址与接收 token 归该应用管理，不新增订阅者类型或绑定表。发现（<code>GET /api/v1/apps</code>、<code>amg_catalog</code>）公开 <code>App.resources</code> 元数据（标识、名称、状态与投递地址），不含 token；接收统一走普通 <code>amg_subscribe</code>（<code>app=inbox</code>，用 <code>data.inbox_id</code> eq 目标资源 ID 过滤本资源），并必须在标准 <code>Authorization</code> 头携带该 Inbox 的 token；资源 <code>channel</code> 只是投递地址，不作为订阅过滤条件。普通 Agent 工具不能重新查询或补发 token。</p>

      <h4>创建命名收件箱</h4>
      <div class="rows" style="padding:12px;display:flex;gap:10px;align-items:center;">
        <input id="inbox-name-inp" class="finp" placeholder="收件箱名称 (例如: 评审队列 / 协调员)" style="flex:1;">
        <button class="btn pri" data-create-inbox${S.inboxCreating ? ' disabled' : ''}>${S.inboxCreating ? '创建中…' : '创建收件箱'}</button>
      </div>
      ${S.newInboxToken ? `
        <div class="oknote" style="margin-top:10px;">
          收件箱 <strong>${escapeHtml(S.newInboxName || '')}</strong> 创建成功！接收凭据（token，仅创建时返回一次，请妥善保存）:
          <div class="cred" style="margin-top:6px;">
            <code>${escapeHtml(S.newInboxToken)}</code>
            <button class="btn" data-copy-text="${escapeHtml(S.newInboxToken)}">复制</button>
          </div>
        </div>
      ` : ''}

      <h4>资源列表 (${resources.length})</h4>
      <div class="rows">
        ${resourceRows || '<div class="row"><div class="grow d">尚无 Inbox 资源。在上方或由 Agent 调用 <code>amg_inbox_create</code> 申请命名收件箱后在此出现。</div></div>'}
      </div>

      <h4>管理操作（人只读查看凭据 / 关闭）</h4>
      ${lockPanel}
      ${S.mgmtError ? `<p class="cap" style="color:var(--dot);">管理作用域错误：${escapeHtml(S.mgmtError)}</p>` : ''}
      <p class="cap">受保护应用（如 Inbox）的内容读取按"本次请求实际携带的接收凭据"裁定：Pad 会经资源凭据接口取到对应资源的接收 token，再以接收方 Bearer 读取该资源的事件列表、保留历史与事件详情；取不到凭据时受保护内容照实被网关拒绝（401/403）。查看接收凭据与关闭资源在受信任的本地/可信网络边界下直接执行，接收 token 只在人显式点击时展示；已消费消息不承诺还能回读，此处的只读查看不会改变 Agent 的已读状态。</p>
    </section>
  `;
}

function renderSourcesPage() {
  if (S.page === 'runtimes') {
    return `
      <section class="page">
        <h2>Runtime 目录</h2>
        <p class="lead">由插件注册的 Runtime 执行环境。新建会话使用订阅快照指定的 Runtime；在线状态由后台心跳更新，已创建会话的交互入口显示在事件详情中。</p>

        <h4>已注册 Runtime 列表 (${S.runtimes.length})</h4>
        <div class="rows">
          ${S.runtimes.map(r => `
            <div class="row">
              <div class="grow">
                <div class="t">
                  ${escapeHtml(r.name || r.id)} <span class="tag mono">${escapeHtml(r.id)}</span>
                  <span class="tag ${r.online ? 'ok' : 'dot'}">${r.online ? '在线' : '离线'}</span>
                </div>
                <div class="d" style="margin-top:3px;">
                  支持的 Harness: <code>${escapeHtml((r.harnesses || []).length ? r.harnesses.join(', ') : '未限定 Harness')}</code>${r.plugin_id ? ` · 所属插件: <code>${escapeHtml(r.plugin_id)}</code>` : ''}
                </div>
                ${r.description ? `<div class="d" style="margin-top:2px;">${escapeHtml(r.description)}</div>` : ''}
              </div>
            </div>
          `).join('') || `<div class="row"><div class="grow d">${S.runtimesError ? `Runtime 目录读取失败：${escapeHtml(S.runtimesError)}` : '暂无已注册 Runtime'}</div></div>`}
        </div>

        <h4>查询方式</h4>
        <pre class="snip" style="margin-top:10px;">amg tool amg_runtimes --session &lt;SESSION-ID&gt;
GET /api/v1/runtimes</pre>
        <p class="cap">工具侧与 HTTP 侧返回同一份 Runtime 目录快照，后台心跳持续更新在线状态。</p>
      </section>
    `;
  }

  if (S.page === 'plugins') {
    return `
      <section class="page">
        <h2>插件管理</h2>
        <p class="lead">已安装的平台插件与行为扩展。安装或停用插件仅控制事件源与动作，不修改历史事件与会话订阅。</p>

        <h4>安装新插件</h4>
        <div class="rows" style="padding:12px;display:flex;gap:10px;align-items:center;">
          <input id="plugin-path-inp" class="finp mono" placeholder="插件清单路径（绝对路径，或相对配置文件目录）" style="flex:1;">
          <button class="btn pri" data-install-plugin>安装插件</button>
        </div>
        <p class="cap">与 <code>amg plugin install &lt;PATH&gt;</code> 等价；也可在 <code>examples/amg.json</code> 的 <code>plugins</code> 数组中列出，随 <code>amg serve --config</code> 一并装载（相对路径按配置文件所在目录解析）。</p>

        <h4>已安装插件列表 (${S.plugins.length})</h4>
        <div class="rows">
          ${S.plugins.map(p => `
            <div class="row">
              <div class="grow">
                <div class="t">${escapeHtml(p.name || p.id)} <span class="tag mono">v${escapeHtml(p.version || '1.0.0')}</span></div>
                <div class="d">提供应用: ${(p.apps || []).map(a => `<span class="tag">${escapeHtml(a.name || a.id)}</span>`).join(' ') || '无 App 行为插件'}</div>
              </div>
              <button class="btn ${p.enabled ? '' : 'pri'}" data-toggle-plugin="${escapeHtml(p.id)}" data-plugin-status="${p.enabled ? 'true' : 'false'}">
                ${p.enabled ? '停用' : '启用'}
              </button>
              <button class="btn danger" data-delete-plugin="${escapeHtml(p.id)}">卸载</button>
            </div>
          `).join('') || '<div class="row"><div class="grow d">暂无已安装插件</div></div>'}
        </div>
      </section>
    `;
  }

  if (S.page === 'inbox') {
    return renderInboxPage();
  }

  const app = S.apps.find(a => a.id === S.page) || { id: S.page, name: getAppInfo(S.page).name, fields: [] };
  const fields = app.fields || [];

  return `
    <section class="page">
      <h2>${escapeHtml(app.name || app.id)}</h2>
      <p class="lead">应用唯一标识: <code>${escapeHtml(app.id)}</code> · 所属插件: <code>${escapeHtml(app.plugin_id || '内置')}</code></p>

      <h4>平台声明字段与 Enum 枚举约束 (权威源于 App.Schema 2020-12)</h4>
      <div class="rows">
        ${fields.map(f => {
          const typeList = Array.isArray(f.types) && f.types.length ? f.types : (f.type ? [f.type] : ['any']);
          const typeText = typeList.join(' | ');
          const nullable = typeList.includes('null');
          const enumItems = Array.isArray(f.enum) ? f.enum : [];
          const enumHtml = enumItems.length ? `
            <div style="margin-top:4px;font-size:11.5px;color:var(--ink-2);">
              枚举值 (Enum): ${enumItems.map(v => `<code style="background:var(--list);padding:1px 5px;border-radius:4px;margin-right:4px;">${escapeHtml(formatJsonValue(v))}</code>`).join('')}
            </div>
          ` : '';
          const nullableHtml = nullable ? `
            <div style="margin-top:4px;font-size:11.5px;color:var(--ink-2);">含 <code>null</code>：允许显式空值（nullable）。空值与“字段缺失”不同，缺失不参与匹配。</div>
          ` : '';
          return `
            <div class="row">
              <div style="width:240px;flex:none;"><span class="tag mono">${escapeHtml(f.path)}</span></div>
              <div style="width:150px;flex:none;"><span class="tag mono">${escapeHtml(typeText)}</span>${nullable ? ' <span class="tag">nullable</span>' : ''}</div>
              <div class="grow d">
                ${escapeHtml(f.description || '')}
                ${nullableHtml}
                ${enumHtml}
              </div>
            </div>
          `;
        }).join('') || '<div class="row"><div class="grow d">该应用未声明可过滤字段，无可用于 eq/in 的过滤条件</div></div>'}
      </div>

      <h4>支持平台事件类型 (精确 type in 目录)</h4>
      <div class="chipline">
        ${(app.event_types || []).map(t => `<span class="tag mono">${escapeHtml(t)}</span>`).join('') || '<span class="tag">全量事件</span>'}
      </div>
      ${app.delivery && (app.delivery.modes || []).length ? `
        <h4>交付模式声明 (App.delivery · Core 按此校验订阅)</h4>
        <div class="rows">
          <div class="row">
            <div class="flbl">支持模式</div>
            <div class="chipline">${app.delivery.modes.map(m => `<span class="tag mono">${escapeHtml(m)}</span>`).join('')}</div>
          </div>
          <div class="row">
            <div class="flbl">默认模式</div>
            <div class="grow d"><code>${escapeHtml(app.delivery.default_mode || '-')}</code> · 默认通知: <code>${app.delivery.default_notify ? 'on' : 'off'}</code></div>
          </div>
          ${Object.entries(app.delivery.by_event_type || {}).map(([et, modes]) => `
            <div class="row">
              <div style="width:240px;flex:none;"><span class="tag mono">${escapeHtml(et)}</span></div>
              <div class="grow d">${modes.map(m => `<span class="tag mono">${escapeHtml(m)}</span>`).join(' ')}</div>
            </div>
          `).join('')}
        </div>
        <p class="cap">订阅按 App 声明校验：请求未给 mode 时取默认模式，未给 enable-notify 时取默认通知；按事件类型声明的子集逐类校验。</p>
      ` : ''}
      ${(app.resources || []).length ? `
        <h4>公开资源 (App.resources · 不含 token)</h4>
        <div class="rows">
          ${(app.resources || []).map(r => `
            <div class="row">
              <div class="grow">
                <div class="t">${escapeHtml(r.name || r.id)} <span class="tag mono">${escapeHtml(r.id)}</span>${r.status ? ` <span class="tag ${r.status === 'closed' ? 'off' : 'ok'}">${escapeHtml(r.status)}</span>` : ''}</div>
                <div class="d">投递地址: <code>${escapeHtml(r.channel || (r.delivery && r.delivery.path) || '-')}</code></div>
              </div>
            </div>
          `).join('')}
        </div>
        <p class="cap">发现接口只返回标识、名称、状态与投递地址；接收 token 不在公开资源中，只有创建结果一次性下发，或在受信任的网络边界内经管理作用域接口查看。</p>
      ` : ''}

      ${renderVaultSection(app.id)}

      ${app.schema ? `
        <h4>平台权威 Schema 2020-12 (JSON Schema)</h4>
        <details style="margin:8px 0;background:var(--surface);border:1px solid var(--line-soft);border-radius:var(--r2);padding:10px 14px;">
          <summary style="font-size:12.5px;font-weight:600;cursor:pointer;color:var(--ink-2);">点击展开完整 JSON Schema 契约</summary>
          <pre style="margin-top:10px;font:11.5px/1.6 var(--mono);background:var(--list);padding:12px;border-radius:var(--r1);overflow-x:auto;">${escapeHtml(typeof app.schema === 'string' ? app.schema : JSON.stringify(app.schema, null, 2))}</pre>
        </details>
      ` : ''}

      <h4>通知模板 (确定性模板非模型摘要)</h4>
      <div class="rows">
        <div class="row">
          <div class="flbl">标题模板</div>
          <div class="grow tpl">${escapeHtml(app.title_template || `缺省: ${app.name || app.id}`)}</div>
        </div>
        <div class="row">
          <div class="flbl">正文模板</div>
          <div class="grow tpl">${escapeHtml(app.body_template || '{body}')}</div>
        </div>
      </div>
      <p class="cap">标题限 40 字符，正文限 120 字符，超长由 AMG 确定性截断，保存与生成过程绝不调用大模型。</p>

      <h4>统一订阅维护说明</h4>
      <div class="rows" style="padding:14px;">
        <div style="font-size:13px;color:var(--ink-2);line-height:1.6;">
          订阅通过配置文件 (<code>examples/amg.json</code>) 或 CLI (<code>amg subscription put</code> / <code>amg subscription delete</code>) 维护，界面只读展示。in-session 订阅归属创建它的会话并在会话结束时失效；new-session 订阅归属稳定 owner，匹配时按创建时快照拉起新 Session。过滤条件即上述 Schema 字段与 Enum 枚举声明，严格 eq/in 且全条件 AND。
        </div>
      </div>
    </section>
  `;
}

function renderConnectPage() {
  return `
    <section class="page">
      <h2>接入引导</h2>
      <p class="lead">AMG 并列提供两大核心能力：<strong>事件渐进式披露</strong>（静默红点不打断、确定性模板摘要压缩、按需 <code>amg_open</code> 读取完整详情）与<strong>new-session 订阅按显式规则拉起新会话</strong>（无会话运行时，命中订阅自动按创建时快照启动新 Session）。</p>

      <div class="guide">
        <div class="gstep">
          <div>
            <h3>查看订阅规则与 Agent 设定</h3>
            <p>在「订阅」页选中订阅者，通过「订阅规则」只读查看统一订阅的 mode、app、filters、enable-notify 与启动快照（含 <code>runtime</code> 执行目标）。仅 Agent 级订阅者拥有「Agent 设定」（Runtime、Harness、Workspace、Args），Session 级订阅者不显示该入口。事件命中 new-session 订阅时按创建时快照启动新会话，初始输入仅送模板概要、事件 ID 与处理指令，完整详情由新会话按需调用 <code>amg_open</code> 读取。</p>
            <p><button class="btn pri" data-view="sess">前往订阅页查看</button></p>
          </div>
        </div>

        <div class="gstep">
          <div>
            <h3>选择 Runtime 执行目标</h3>
            <p>每次新建会话都必须确定 Runtime：<code>new-session-setup.runtime</code> 在订阅创建时冻结进启动快照，之后的注册或配置变化不会静默替换执行目标。<code>harness</code> 是 Runtime 内使用的 Agent 宿主，<code>workspace</code> 由所选 Runtime 按其执行环境解释。AMG 只保存订阅、匹配事件、交付创建请求并关联启动结果，不启动 Harness 进程，也没有本机 runner 兜底：Runtime 在线只来自心跳，既不等于创建请求已交付，也不等于会话已创建；权威会话仍以普通登记 <code>POST /api/v1/sessions</code> 回连触发标识为准。</p>
            <div class="rows" style="margin-top:10px;">
              ${S.runtimes.map(r => `
                <div class="row">
                  <div class="grow">
                    <div class="t">${escapeHtml(r.name || r.id)} <span class="tag mono">${escapeHtml(r.id)}</span></div>
                    <div class="d">插件: <code>${escapeHtml(r.plugin_id || '-')}</code>${(r.harnesses || []).length ? ` · Harness: ${(r.harnesses || []).map(h => escapeHtml(h)).join(', ')}` : ' · 未限定 Harness'}${r.description ? ` · ${escapeHtml(r.description)}` : ''}</div>
                  </div>
                  <span class="tag ${r.online ? 'ok' : 'dot'}">${r.online ? '在线' : '离线'}</span>
                </div>
              `).join('') || `<div class="row"><div class="grow d">${S.runtimesError ? `Runtime 目录读取失败：${escapeHtml(S.runtimesError)}` : '尚无已注册 Runtime：插件清单或 initialize 声明 runtimes 后在此出现'}</div></div>`}
            </div>
            <pre class="snip" style="margin-top:10px;">amg tool amg_runtimes --session &lt;SESSION-ID&gt;
GET /api/v1/runtimes</pre>
          </div>
        </div>

        <div class="gstep">
          <div>
            <h3>事件渐进式披露路径（计数 → 概要 → 按需详情）</h3>
            <p>通知与初始输入只送确定性模板摘要与事件标识（非模型摘要）；未开通知的静默事件只累积红点不打断 Agent，完整保留在应用列表中，由 Agent 空闲时按 <code>amg_apps</code> → <code>amg_app</code> → <code>amg_open</code> 逐层按需读取。</p>
          </div>
        </div>

        <div class="gstep">
          <div>
            <h3>通过 amg_catalog 发现 Schema/枚举 并通过 amg_validate 严格校验规则</h3>
            <p>Agent 在编写 monitor 监听规则前，无需猜测模糊语法，而是直接调用 <code>amg_catalog</code> 发现目标应用的平台 Schema、声明字段目录与 Enum 枚举约束；再调用 <code>amg_validate</code> 执行严格类型与枚举校验：</p>
            <div class="opts">
              <div class="rows opt">
                <div class="t">1. 发现应用权威 Schema 目录</div>
                <p>读取平台事件类型、声明字段类型与合法枚举值：</p>
                <pre class="snip">amg tool amg_catalog --session SESSION --json '{"app_id":"github"}'</pre>
              </div>
              <div class="rows opt">
                <div class="t">2. 精确校验规则 (无泛型 DSL)</div>
                <p>严格检查路径存在性、eq/in 与 Enum 约束：</p>
                <pre class="snip">amg tool amg_validate --session ID --json '{"app_id":"github","conditions":[{"path":"data.check_run.conclusion","op":"eq","value":"failure"}]}'</pre>
              </div>
            </div>
          </div>
        </div>

        <div class="gstep">
          <div>
            <h3>启动本地网关并选择接入方式</h3>
            <p>网关读入 JSON 配置文件（App / Agent 设定 / 订阅），并同时提供管理界面、HTTP API 与 MCP；实际监听地址由 <code>amg serve --listen</code> 决定并在启动时打印：</p>
            <pre class="snip">amg serve --data-dir .amg/data --config examples/amg.json
# 启动输出: AMG listening http://127.0.0.1:17890</pre>
            <p><code>AMG_URL</code> 为统一入口地址（默认 <code>http://127.0.0.1:17890</code>），CLI、MCP 客户端与 Harness 扩展共用同一地址；<code>--listen</code> 改地址后，用 <code>AMG_URL</code>（或 CLI 的 <code>--url</code>）指向它。</p>
            <div class="opts" style="margin-top:12px;">
              <div class="rows opt">
                <div class="t">Harness 插件接入</div>
                <p>整个实例接入；通知会自动注入当前会话（OMP 扩展挂载），扩展用 <code>AMG_URL</code> 指回网关。</p>
                <pre class="snip">AMG_URL=http://127.0.0.1:17890 omp --extension /ABS/amg/extensions/omp/index.ts</pre>
              </div>
              <div class="rows opt">
                <div class="t">单会话 MCP 接入</div>
                <p>单个独立会话接入；所有 Agent 工具调用都必须携带 <code>X-AMG-Session-ID</code>。</p>
                <pre class="snip">{ "mcpServers": { "amg": {
  "url": "http://127.0.0.1:17890/mcp",
  "headers": { "X-AMG-Session-ID": "HARNESS_SESSION_ID" } } } }</pre>
                <p style="margin-top:8px;"><strong>优先使用 Harness 给出的真实会话 UUID</strong> 作为 <code>X-AMG-Session-ID</code>；Harness 扩展接入时由扩展自动登记并附带，无需手工配置。手工 <code>amg session register</code> 不传 <code>id</code> 时，AMG 签发一个自注册 ID（<strong>不是 Harness UUID</strong>）并在响应中返回。<strong>该头部为 REQUIRED：缺失或未知会话会被 API 直接拒绝</strong>（<code>AMG Session ID is required</code> / <code>unknown AMG Session ID</code>）。</p>
                <pre class="snip">amg session register --json '{"kind":"session","title":"本地开发会话"}'
amg session register --json '{"id":"REPLACE_WITH_HARNESS_UUID","kind":"session","title":"本地开发会话"}'</pre>
              </div>
            </div>
            <p style="margin-top:10px;">订阅统一走 <code>amg_subscribe</code>：<code>mode</code> 默认 <code>in-session</code>（随创建会话结束失效，绝不会意外拉起新会话），<code>new-session</code> 在匹配时按创建时快照启动新会话；<code>filters</code> 为严格 eq/in 全条件 AND，<code>enable-notify</code> 只控制通知开关；<code>once</code> 在首个匹配事件落地后终止（只停止未来动作，已启动会话不受影响），<code>deadline</code>（RFC3339，须在未来）到期即终止，事件只在到达时间早于截止时匹配：</p>
            <pre class="snip">amg tool amg_subscribe --session 4f2a --json '{"app":"github","filters":[{"path":"data.repository.full_name","op":"eq","value":"Arcadia822/amg"}],"enable-notify":true}'
amg tool amg_subscriptions --session 4f2a --json '{}'</pre>
          </div>
        </div>

        <div class="gstep">
          <div>
            <h3>无插件时异步等待通知 / 具名 Inbox 与 Task 消息</h3>
            <p>无内置监听能力的 Harness 可在后台任务中调用 <code>amg_wait</code> 等待通知；<code>amg_send</code> 只投向具名 Inbox（<code>session.&lt;id&gt;</code> / <code>agent.&lt;owner&gt;</code> 默认地址已停用），读取该 Inbox 还需其 token 与绑定的 profile tuple。CLI 用 <code>--session</code>（或环境变量 <code>AMG_SESSION_ID</code>）标明归属会话，作用等同 HTTP/MCP 的 <code>X-AMG-Session-ID</code> 头部；<code>--token-file</code> 指向私有凭据文件，token 绝不作为工具参数。CLI 单次调用有超时上限（6 分钟），<code>amg_wait</code> 的 <code>timeout_ms</code> 上限为 <code>300000</code>：</p>
            <pre class="snip">amg tool amg_wait --session 4f2a --json '{"timeout_ms":300000}'
amg tool amg_notifications --session 4f2a --json '{}'
# 1. 在长期接收身份下创建具名 Inbox，把 token 写入该配置的私有凭据文件（0600）
amg tool amg_inbox_create --session 4f2a --json '{"name":"任务进展"}'
printf '%s' "$INBOX_TOKEN" > ~/.config/amg/receiver.token && chmod 600 ~/.config/amg/receiver.token
# 2. 接收方用 token 显式订阅该实例，实例由 channel 指明
amg tool amg_subscribe --session 4f2a --token-file ~/.config/amg/receiver.token --json '{"app":"inbox","channel":"inbox.<收件箱ID>","enable-notify":false}'
# 3. 发送方按稳定 Inbox ID 单向投递，不需要 token
amg tool amg_send --session 4f2a --json '{"format":"amg.message.v1","target":"inbox.<收件箱ID>","title":"任务进展","content":"任务进展更新","data":{}}'</pre>
            <p><code>reply_to</code> 为空是具名 Inbox 的单向投递事实，接收方不能据此逐个回复；需要双向问答时由 Task 参与者调用 <code>amg_task_message</code>，其回复地址为 <code>agent://@amg/&lt;task_id&gt;</code>。</p>
            <p><code>amg_wait</code> 被唤醒或超时返回后，用 <code>amg_notifications</code> 读取通知概要；等待与读取都不会标记已看。</p>
          </div>
        </div>
      </div>

      <h4>底层 Agent 工具字典</h4>
      <div class="rows tools">
        ${TOOLS.map(([t, d]) => `
          <div class="row">
            <div class="t">${t}</div>
            <div class="grow d" style="font-size:13px;color:var(--ink-2);">${d}</div>
          </div>
        `).join('')}
      </div>
    </section>
  `;
}

function needsKindLabel(kind) {
  switch (kind) {
    case 'human_gate': return '人工关卡';
    case 'blocked_run': return '运行阻塞';
    case 'proposal_authorization': return '提案待批';
    case 'watch_circuit_tripped': return 'Watch 熔断';
    default: return kind || '待处理';
  }
}

function renderOverviewPage() {
  const data = S.overview.data;
  const totals = data?.totals || {};
  const needsYou = Array.isArray(data?.needs_you) ? data.needs_you : [];
  const waiting = Array.isArray(data?.waiting_coordinator) ? data.waiting_coordinator : [];
  const projects = Array.isArray(data?.projects) ? data.projects : [];
  const journal = Array.isArray(data?.recent_journal) ? data.recent_journal : [];
  const groups = Array.isArray(data?.groups) ? data.groups : [];
  const hasNeeds = Number(totals.needs_you || needsYou.length || 0) > 0;

  return `
    <section class="page ov-page">
      <div class="ov-top">
        <div>
          <div class="ov-title-row">
            <h2>总览 · Outcome Threads</h2>
            <span class="ov-pill readonly">只读投影</span>
          </div>
          <p class="lead">聚合展示需要人工决策的 <strong>Needs You</strong>、后台协调中的主线、最近交付日记与讨论群（不提供派发或审批写操作）。</p>
        </div>
        <form class="ov-form" data-overview-repo-form>
          <input id="ov-repo-inp" class="finp" type="text" placeholder="按项目绝对路径筛选（可选，留空显示全部心跳项目）" value="${escapeHtml(S.overview.repo)}">
          <button class="btn pri" type="submit">查看</button>
          ${S.overview.repo ? '<button class="btn" type="button" data-clear-overview-repo">清除</button>' : ''}
          <button class="btn" type="button" data-refresh-overview>${S.overview.loading ? '刷新中…' : '刷新'}</button>
        </form>
      </div>

      ${S.overview.error ? `<div class="ov-banner err">读取总览失败：${escapeHtml(S.overview.error)}</div>` : ''}

      <div class="ov-banner ${hasNeeds ? 'needs' : 'ok'}">
        <div class="ov-banner-main">${escapeHtml(data?.headline || (S.overview.loading ? '正在加载只读总览…' : '等待数据加载'))}</div>
        <div class="ov-banner-meta num">
          ${data?.query_repo ? `<span>筛选仓库：<code>${escapeHtml(data.query_repo)}</code></span>` : ''}
          ${data?.generated_at ? `<span>更新于 ${escapeHtml(formatTime(data.generated_at))}</span>` : ''}
        </div>
      </div>

      <div class="ov-stats num">
        <div class="ov-stat ${hasNeeds ? 'alert' : ''}">
          <div class="ov-stat-k">Needs You</div>
          <div class="ov-stat-v">${Number(totals.needs_you || 0)}</div>
        </div>
        <div class="ov-stat">
          <div class="ov-stat-k">后台协调中</div>
          <div class="ov-stat-v">${Number(totals.waiting_coordinator || 0)}</div>
        </div>
        <div class="ov-stat">
          <div class="ov-stat-k">运行总数 / 活跃</div>
          <div class="ov-stat-v">${Number(totals.total_runs || 0)} / ${Number(totals.active_runs || 0)}</div>
        </div>
        <div class="ov-stat">
          <div class="ov-stat-k">待批提案</div>
          <div class="ov-stat-v">${Number(totals.pending_proposals || 0)}</div>
        </div>
        <div class="ov-stat">
          <div class="ov-stat-k">讨论群</div>
          <div class="ov-stat-v">${groups.length}</div>
        </div>
      </div>

      ${!data ? '' : (!data.available ? `
        <div class="ov-section ov-degraded">
          <div class="ov-sec-h">
            <h3>Factory 插件未就绪</h3>
            <span class="ov-pill">${escapeHtml(data.reason || 'factory_plugin_not_installed')}</span>
          </div>
          <p class="cap">尚未检测到提供 <code>factory_overview</code> 的外部 Factory 插件。安装并在任意会话调用 <code>factory_heartbeat_repos</code> 注册项目后，即可在此查看 Outcome Threads 与 Needs You。</p>
          ${data.install_hint ? `
            <div class="cred">
              <code>${escapeHtml(data.install_hint)}</code>
              <button class="btn" type="button" data-copy-hint="${escapeHtml(data.install_hint)}">复制安装命令</button>
            </div>
          ` : ''}
        </div>
      ` : `
        <div class="ov-section ov-needs">
          <div class="ov-sec-h">
            <h3>Needs You · 需人工决策或授权</h3>
            <span class="ov-pill ${needsYou.length > 0 ? 'alert' : 'ok'} num">${needsYou.length}</span>
          </div>
          ${needsYou.length === 0 ? '<div class="ov-empty ok">当前没有需要人工决策或授权的阻塞项。</div>' : `
            <div class="ov-list">
              ${needsYou.map((item) => `
                <div class="ov-card needs">
                  <div class="ov-card-head">
                    <span class="ov-pill alert">${escapeHtml(needsKindLabel(item.kind))}</span>
                    <strong>${escapeHtml(item.thread_id || item.id || item.kind)}</strong>
                    ${item.workflow_id ? `<span class="ov-meta">${escapeHtml(item.workflow_id)}</span>` : ''}
                    ${item.node_id ? `<span class="ov-meta">node=${escapeHtml(item.node_id)}</span>` : ''}
                    ${item.stall_class ? `<span class="ov-meta">${escapeHtml(item.stall_class)}</span>` : ''}
                    <span class="ov-spacer"></span>
                    ${item.updated_at ? `<span class="ov-meta num">${escapeHtml(formatTime(item.updated_at))}</span>` : ''}
                  </div>
                  <div class="ov-card-body">${escapeHtml(item.summary || '')}</div>
                  ${item.repo ? `<div class="ov-card-foot mono">${escapeHtml(item.repo)}</div>` : ''}
                </div>
              `).join('')}
            </div>
          `}
        </div>

        <div class="ov-section ov-waiting">
          <div class="ov-sec-h">
            <h3>后台协调中 · Waiting Coordinator</h3>
            <span class="ov-pill num">${waiting.length}</span>
          </div>
          ${waiting.length === 0 ? '<div class="ov-empty">当前没有处于后台协调推进中的主线。</div>' : `
            <div class="rows">
              ${waiting.map((th) => `
                <div class="row ov-row">
                  <div class="grow">
                    <div class="t">
                      <span>${escapeHtml(th.thread_id)}</span>
                      ${th.recommended_target ? `<span class="ov-pill">${escapeHtml(th.recommended_target)}</span>` : ''}
                      ${th.status ? `<span class="ov-meta">${escapeHtml(th.status)}</span>` : ''}
                      ${th.node_id ? `<span class="ov-meta">node=${escapeHtml(th.node_id)}</span>` : ''}
                    </div>
                    <div class="d">${escapeHtml(th.summary || '')}</div>
                    ${th.repo ? `<div class="ov-card-foot mono">${escapeHtml(th.repo)}</div>` : ''}
                  </div>
                  <div class="ov-meta num">活跃 ${Number(th.active_count || 0)} · 运行 ${Number(th.runs_count || 0)}</div>
                </div>
              `).join('')}
            </div>
          `}
        </div>

        ${projects.length === 0 ? '' : `
          <div class="ov-section ov-projects">
            <div class="ov-sec-h">
              <h3>已纳入项目状态</h3>
              <span class="ov-pill num">${projects.length}</span>
            </div>
            <div class="rows">
              ${projects.map((p) => `
                <div class="row ov-row">
                  <div class="grow">
                    <div class="t mono">${escapeHtml(p.repo)}</div>
                    ${p.error
                      ? `<div class="d ov-err-text">读取异常：${escapeHtml(p.error)}</div>`
                      : `<div class="d">${escapeHtml(p.headline || '')}</div>`}
                  </div>
                  <div class="ov-tags">
                    ${p.watch_circuit?.tripped ? '<span class="ov-pill alert">Watch 已熔断</span>' : ''}
                    ${p.monitor?.dormant ? '<span class="ov-pill">Monitor 休眠</span>' : ''}
                    ${!p.error ? `<span class="ov-meta num">总运行 ${Number(p.counts?.total_runs || 0)}</span>` : ''}
                  </div>
                </div>
              `).join('')}
            </div>
          </div>
        `}

        <div class="ov-section ov-journal">
          <div class="ov-sec-h">
            <h3>最近交付日记 · Journal</h3>
            <span class="ov-pill num">${journal.length}</span>
          </div>
          ${journal.length === 0 ? '<div class="ov-empty">尚无终态运行日记记录。</div>' : `
            <div class="rows">
              ${journal.map((j) => `
                <div class="row ov-row">
                  <div class="grow">
                    <div class="t">
                      <span class="ov-pill">${escapeHtml(j.status || '-')}</span>
                      <span>${escapeHtml(j.workflow_id || '-')}</span>
                      ${j.run_id ? `<code class="ov-meta">${escapeHtml(j.run_id)}</code>` : ''}
                    </div>
                    <div class="d">${escapeHtml(j.summary || '')}</div>
                    ${j.repo ? `<div class="ov-card-foot mono">${escapeHtml(j.repo)}</div>` : ''}
                  </div>
                  <div class="ov-meta num">${escapeHtml(j.timestamp || j.month || '')}</div>
                </div>
              `).join('')}
            </div>
          `}
        </div>
      `)}

      <div class="ov-section ov-groups">
        <div class="ov-sec-h">
          <h3>讨论群 · Groups</h3>
          <span class="ov-pill num">${groups.length}</span>
        </div>
        ${groups.length === 0 ? '<div class="ov-empty">尚未创建讨论群。</div>' : `
          <div class="rows">
            ${groups.map((g) => `
              <div class="row ov-row">
                <div class="grow">
                  <div class="t">
                    <span>${escapeHtml(g.title || g.key || g.id)}</span>
                    ${g.title && g.key ? `<span class="ov-meta">${escapeHtml(g.key)}</span>` : ''}
                    <span class="ov-pill">${g.kind === 'temporary' ? '临时群' : '持久群'}</span>
                    ${g.status === 'closed'
                      ? `<span class="ov-pill">已关闭${g.close_reason ? ` · ${escapeHtml(g.close_reason)}` : ''}</span>`
                      : (g.stopped ? `<span class="ov-pill alert">已急停${g.stopped_by ? ` · ${escapeHtml(g.stopped_by)}` : ''}</span>` : '<span class="ov-pill ok">运行中</span>')}
                  </div>
                  <div class="ov-tags" style="margin-top:6px;">
                    ${(Array.isArray(g.members) ? g.members : []).map((m) => `<span class="ov-pill">${escapeHtml(m.handle)} → ${escapeHtml(m.owner_id || m.session_id)}</span>`).join('')}
                  </div>
                </div>
                <div class="ov-meta mono">${escapeHtml(g.id)}</div>
              </div>
            `).join('')}
          </div>
        `}
      </div>
    </section>
  `;
}

function render() {
  const container = document.getElementById('app');
  if (!container) return;

  const bannerText = statusBannerText();
  const staleBanner = bannerText ? `
    <div id="stale-data-banner" style="position:fixed;top:0;left:68px;right:0;z-index:99;background:var(--dot-soft);color:oklch(0.38 0.15 33);font-size:12px;padding:6px 16px;box-shadow:0 1px 3px rgba(0,0,0,0.1);">
      ${escapeHtml(bannerText)}
    </div>
  ` : '';

  if (S.view === 'overview') {
    container.innerHTML = `
      ${staleBanner}
      <div class="window wide">
        ${renderRail()}
        ${renderOverviewPage()}
      </div>
    `;
  } else if (S.view === 'sess') {
    container.innerHTML = `
      ${staleBanner}
      <div class="window">
        ${renderRail()}
        ${renderSubscribersList()}
        <div class="main">
          <section class="chat">${renderPad(S.sess)}</section>
        </div>
      </div>
    `;
  } else if (S.view === 'sources') {
    container.innerHTML = `
      ${staleBanner}
      <div class="window">
        ${renderRail()}
        ${renderSourcesList()}
        <div class="main">
          ${renderSourcesPage()}
        </div>
      </div>
    `;
  } else {
    container.innerHTML = `
      ${staleBanner}
      <div class="window wide">
        ${renderRail()}
        ${renderConnectPage()}
      </div>
    `;
  }
  S.lastSnapshot = dataSnapshot();
}

document.addEventListener('click', async (e) => {
  const t = e.target.closest('button');
  if (!t) return;
  const d = t.dataset;

  if ('brandMotion' in d) {
    brandMotionPaused = !brandMotionPaused;
    t.querySelector('img').src = `brand/${brandMotionPaused ? 'amg-mark.svg' : 'amg-mark-animated.svg'}`;
    t.setAttribute('aria-pressed', String(brandMotionPaused));
    t.setAttribute('aria-label', brandMotionPaused ? '播放 AMG 图标动画' : '暂停 AMG 图标动画');
    t.title = `${brandMotionPaused ? '播放' : '暂停'} AMG 图标动画`;
    return;
  }

  if (d.view) {
    S.view = d.view;
    S.sheet = false;
    S.nc = false;
    render();
    if (d.view === 'overview') {
      await fetchOverview();
      render();
    }
    return;
  }

  if ('refreshOverview' in d) {
    render();
    await fetchOverview();
    render();
    return;
  }

  if ('clearOverviewRepo' in d) {
    await fetchOverview('');
    render();
    return;
  }

  if (d.copyHint) {
    try {
      await copyTextToClipboard(d.copyHint);
    } catch (err) {
      alert(`复制失败: ${err.message}`);
    }
    return;
  }

  if (d.sess) {
    S.sess = d.sess;
    S.pad = 'home';
    S.sheet = false;
    S.nc = false;
    try {
      await fetchPadData(S.sess);
      S.isStale = false;
    } catch (err) {
      S.isStale = true;
      S.lastError = err.message;
    }
    render();
    return;
  }

  if ('padHome' in d) {
    S.pad = 'home';
    render();
    return;
  }
  if (d.openApp) {
    S.pad = 'app';
    S.papp = d.openApp;
    S.appScope = 'received';
    S.appCursor = '';
    S.appNextCursor = '';
    S.appHistoryGap = false;
    try {
      await fetchAppEvents(S.sess, S.papp, '');
      S.isStale = false;
    } catch (err) {
      S.isStale = true;
      S.lastError = err.message;
    }
    render();
    return;
  }
  if (d.openEvent) {
    S.pad = 'detail';
    S.pev = d.openEvent;
    S.nc = false;
    try {
      await fetchEventDetail(S.sess, S.pev);
      S.isStale = false;
    } catch (err) {
      S.isStale = true;
      S.lastError = err.message;
    }
    render();
    return;
  }
  if (d.backApp) {
    S.pad = 'app';
    S.papp = d.backApp;
    try {
      await fetchAppEvents(S.sess, S.papp, S.appCursor);
      S.isStale = false;
    } catch (err) {
      S.isStale = true;
      S.lastError = err.message;
    }
    render();
    return;
  }

  if (d.clearBadges) {
    try {
      // 红点是“每个受保护资源各自 channel 的分段计数”：按资源分别清除后才与显示的一致。
      await clearScoped({ target: 'badges', app_id: d.clearBadges });
      await fetchPadData(S.sess);
      await fetchAppEvents(S.sess, d.clearBadges, S.appCursor);
    } catch (err) {
      alert(`清除红点失败: ${err.message}`);
    }
    render();
    return;
  }

  if ('clearNotifications' in d) {
    try {
      // 清除通知不带 app_id：公开应用的通知用一次无凭据调用清掉，受保护应用按资源分别清除。
      await clearScoped({ target: 'notifications' });
      await fetchPadData(S.sess);
    } catch (err) {
      alert(`清除通知失败: ${err.message}`);
    }
    render();
    return;
  }

  if (d.toggleScope) {
    S.appScope = S.appScope === 'retained' ? 'received' : 'retained';
    S.appCursor = '';
    S.appNextCursor = '';
    S.appHistoryGap = false;
    try {
      await fetchAppEvents(S.sess, d.toggleScope, '');
    } catch (err) {
      alert(`切换范围失败: ${err.message}`);
    }
    render();
    return;
  }

  if (d.loadNextEvents) {
    try {
      await fetchAppEvents(S.sess, d.loadNextEvents, d.cursor || '');
    } catch (err) {
      alert(`加载历史失败: ${err.message}`);
    }
    render();
    return;
  }

  if (d.loadFirstEvents) {
    try {
      await fetchAppEvents(S.sess, d.loadFirstEvents, '');
    } catch (err) {
      alert(`加载历史失败: ${err.message}`);
    }
    render();
    return;
  }

  if ('createInbox' in d) {
    const name = document.getElementById('inbox-name-inp')?.value?.trim() || '';
    if (!name) return alert('请输入收件箱名称');
    S.inboxCreating = true;
    render();
    try {
      const res = await api('/tools/amg_inbox_create', {
        method: 'POST',
        headers: S.sess ? { 'X-AMG-Session-ID': S.sess } : {},
        body: JSON.stringify({ name }),
      });
      if (res && typeof res === 'object') {
        S.newInboxToken = res.token || '';
        S.newInboxName = (res.inbox && res.inbox.name) || name;
      }
      await fetchAppsAndPlugins();
    } catch (err) {
      alert(`创建收件箱失败: ${err.message}`);
    }
    S.inboxCreating = false;
    render();
    return;
  }

  if (d.closeResource) {
    const appId = d.resourceApp || 'inbox';
    if (!confirm(`确认关闭资源 ${d.closeResource} 吗？关闭后将拒绝新投递与新订阅。`)) {
      return;
    }
    S.mgmtBusy = true;
    S.mgmtError = null;
    render();
    try {
      await managementPost(`/apps/${encodeURIComponent(appId)}/resources/${encodeURIComponent(d.closeResource)}/close`);
      await fetchAppsAndPlugins();
    } catch (err) {
      S.mgmtError = err.message;
      alert(`关闭失败: ${err.message}`);
    }
    S.mgmtBusy = false;
    render();
    return;
  }

  if ('pull' in d) {
    S.nc = !S.nc;
    S.sheet = false;
    render();
    return;
  }

  if (d.sheetToggle) {
    const opening = S.sheet !== d.sheetToggle;
    S.sheet = opening ? d.sheetToggle : false;
    S.nc = false;
    // Runtime 目录按需读取，不进入每秒的 SSE 重取路径。
    if (opening && d.sheetToggle === 'agent') {
      await fetchRuntimes();
    }
    render();
    return;
  }

  if (d.saveAgent) {
    const curSub = S.subscribers.find(s => s.id === d.saveAgent);
    const selectedRuntime = document.getElementById('agent-runtime')?.value?.trim() || '';
    const runtime = selectedRuntime || curSub?.settings?.runtime || curSub?.runtime || '';
    const harness = document.getElementById('agent-harness')?.value?.trim() || '';
    const workspace = document.getElementById('agent-workspace')?.value?.trim() || '';
    const rawArgs = document.getElementById('agent-args')?.value ?? '';
    // 明确约束：textarea 为空 → []；否则按换行拆分并保留每行原始内容（不 trim、不丢弃空行）
    const argv = rawArgs === '' ? [] : rawArgs.split('\n');

    try {
      await saveAgentSettings(d.saveAgent, { runtime, harness, workspace, args: argv });
      S.savedMsg = 'Agent 设定已成功保存并同步';
      S.isStale = false;
    } catch (err) {
      alert(`保存失败: ${err.message}`);
    }
    render();
    return;
  }

  if (d.revealCredential) {
    const appId = d.resourceApp || 'inbox';
    S.mgmtBusy = true;
    S.mgmtError = null;
    render();
    try {
      const res = await managementGet(`/apps/${encodeURIComponent(appId)}/resources/${encodeURIComponent(d.revealCredential)}/credential`);
      S.mgmtRevealed[d.revealCredential] = (res && res.token) || '';
    } catch (err) {
      S.mgmtError = err.message;
    }
    S.mgmtBusy = false;
    render();
    return;
  }
  if (d.hideCredential) {
    delete S.mgmtRevealed[d.hideCredential];
    render();
    return;
  }
  if (d.copyCredential) {
    try {
      await copyTextToClipboard(S.mgmtRevealed[d.copyCredential] || '');
    } catch (err) {
      alert(`复制失败: ${err.message}`);
    }
    return;
  }
  if (d.copyText) {
    try {
      await copyTextToClipboard(d.copyText);
    } catch (err) {
      alert(`复制失败: ${err.message}`);
    }
    return;
  }

  // 凭据与设置：写入/替换把值放在请求体，吊销按当前修订 compare-and-set；揭示是单独一次
  // 显式请求，取回的值只留本页内存，可隐藏也可显式复制。
  if (d.vaultPut) {
    const appId = S.page;
    const inp = document.getElementById(`vault-value-${d.vaultPut}`);
    const value = inp?.value ?? '';
    if (!value) return alert('请先输入要保存的值；要移除已保存的值请用「吊销」。');
    const item = vaultItemsFor(appId).find(i => i.name === d.vaultPut);
    S.vault.busy = true;
    try {
      await managementSend('PUT', `/apps/${encodeURIComponent(appId)}/vault/${encodeURIComponent(d.vaultPut)}`, {
        value,
        // 吊销后的列表项是墓碑（present:false、rev:0），重建必须对准墓碑 revision，
        // 所以用列表带出的 tombstone_rev 兜底；陈旧 rev 仍由服务端 409 拒绝。
        rev: Number(item?.rev) || Number(item?.tombstone_rev) || 0,
      });
      if (inp) inp.value = '';
      await fetchVault(appId);
    } catch (err) {
      alert(`保存失败: ${err.message}`);
    }
    S.vault.busy = false;
    render();
    return;
  }
  if (d.vaultReveal) {
    // 揭示按“点击时的 App + 本次请求代次”绑定：响应回来时如果已经切到别的 App、
    // 别的页面，或被更新的揭示请求取代，整个响应丢弃。A 的值绝不写进 B 的同名条目，
    // 也不能把 B 自己的 busy 误清掉。
    const appId = S.page;
    const name = d.vaultReveal;
    const myGen = (S.vault.gen || 0) + 1;
    S.vault.gen = myGen;
    S.vault.busy = true;
    render();
    let res = null;
    let failure = null;
    try {
      res = await managementGet(`/apps/${encodeURIComponent(appId)}/vault/${encodeURIComponent(name)}/reveal`);
    } catch (err) {
      failure = err;
    }
    if (S.vault.app !== appId || (S.vault.gen || 0) !== myGen || S.page !== appId) {
      return;
    }
    if (failure) {
      alert(`查看失败: ${failure.message}`);
    } else {
      S.vault.revealed = { ...(S.vault.revealed || {}), [name]: (res && res.value) || '' };
    }
    S.vault.busy = false;
    render();
    return;
  }
  if (d.vaultHide) {
    const next = { ...(S.vault.revealed || {}) };
    delete next[d.vaultHide];
    S.vault.revealed = next;
    render();
    return;
  }
  if (d.copyVault) {
    try {
      await copyTextToClipboard((S.vault.revealed || {})[d.copyVault] || '');
    } catch (err) {
      alert(`复制失败: ${err.message}`);
    }
    return;
  }
  if (d.vaultRevoke) {
    const appId = S.page;
    if (!confirm(`确认吊销 ${d.vaultRevoke}？已加载该值的插件进程会被停止，历史事件与会话不受影响。`)) {
      return;
    }
    S.vault.busy = true;
    try {
      await managementSend('DELETE', `/apps/${encodeURIComponent(appId)}/vault/${encodeURIComponent(d.vaultRevoke)}`, {
        rev: Number(d.vaultRev) || 0,
      });
      const next = { ...(S.vault.revealed || {}) };
      delete next[d.vaultRevoke];
      S.vault.revealed = next;
      await fetchVault(appId);
    } catch (err) {
      alert(`吊销失败: ${err.message}`);
    }
    S.vault.busy = false;
    render();
    return;
  }

  if (d.sourcePage) {
    // 离开当前应用页时丢弃已揭示的值：它们只对本页内存有意义，换页即失效；
    // 同时推进代次，让尚未回来的 reveal 响应全部过期。
    leaveVaultPage(d.sourcePage);
    S.page = d.sourcePage;
    if (d.sourcePage === 'runtimes') {
      await fetchRuntimes();
    } else if (d.sourcePage !== 'plugins') {
      // 来源页的应用配置面包含凭据与设置，进入该页时按需读取一次元数据。
      await fetchVault(d.sourcePage);
    }
    render();
    return;
  }
  if (d.goSource) {
    leaveVaultPage(d.goSource);
    S.view = 'sources';
    S.page = d.goSource;
    render();
    return;
  }

  if ('installPlugin' in d) {
    const pathInp = document.getElementById('plugin-path-inp');
    const path = pathInp?.value?.trim();
    if (!path) return alert('请输入插件路径');
    try {
      await api('/plugins', { method: 'POST', body: JSON.stringify({ path }) });
      await fetchAppsAndPlugins();
      alert('插件已安装成功');
      render();
    } catch (err) {
      alert(`安装失败: ${err.message}`);
    }
    return;
  }
  if (d.togglePlugin) {
    const isEnabled = d.pluginStatus === 'true';
    try {
      await api(`/plugins/${encodeURIComponent(d.togglePlugin)}/enabled`, {
        method: 'PUT',
        body: JSON.stringify({ enabled: !isEnabled }),
      });
      await fetchAppsAndPlugins();
      render();
    } catch (err) {
      alert(`修改状态失败: ${err.message}`);
    }
    return;
  }
  if (d.deletePlugin) {
    if (!confirm('确定卸载该插件？')) return;
    try {
      await api(`/plugins/${encodeURIComponent(d.deletePlugin)}`, { method: 'DELETE' });
      await fetchAppsAndPlugins();
      render();
    } catch (err) {
      alert(`卸载失败: ${err.message}`);
    }
    return;
  }
});

document.addEventListener('submit', async (e) => {
  const form = e.target.closest('form[data-overview-repo-form]');
  if (!form) return;
  e.preventDefault();
  const inp = form.querySelector('#ov-repo-inp');
  const repo = inp ? inp.value.trim() : '';
  await fetchOverview(repo);
  render();
});

document.addEventListener('click', (e) => {
  if (S.nc && !e.target.closest('.nc') && !e.target.closest('[data-pull]')) {
    S.nc = false;
    render();
  }
});

let wasTabHidden = document.visibilityState === 'hidden';
document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'hidden') {
    wasTabHidden = true;
    return;
  }
  if (document.visibilityState === 'visible' && wasTabHidden) {
    wasTabHidden = false;
    handleRefreshSignal();
  }
});

async function init() {
  try {
    await refreshAllData();
    S.isStale = false;
  } catch (err) {
    S.isStale = true;
    S.lastError = err.message;
  }
  await fetchRuntimes();
  render();
  initSSE();
}

window.addEventListener('DOMContentLoaded', init);
