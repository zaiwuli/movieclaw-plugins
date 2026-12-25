// =========================================================================
// Unified CMS 115 STRM & Share Direct-Link Hub (built-in single-plugin engine)
// =========================================================================
const P115_BASE = BASE + '/p115';
const P115_STATE_NAMES = {
  scanning: '扫描中', idle: '尚未运行', running: '同步中', completed: '已完成',
  failed: '失败', cancelled: '已停止', interrupted: '上次中断',
  waiting_config: '等待配置', waiting_login: '等待登录'
};
const P115_PAGES = {
  share: ['share_mappings', 'share_receive_cid', 'share_cleanup_hours', 'share_sync_interval_hours', 'share_sidecar_mode'],
  account: ['cookie', 'api_user_agent', 'request_interval', 'retry_cooldown', 'retry_max', 'allow_cloud_changes'],
  strm: ['strm_base_url', 'strm_link_format', 'strm_keep_suffix', 'strm_exist_policy', 'play_mode', 'prefetch_episodes', 'link_cache_minutes'],
  full: ['sync_mode', 'scan_strategy', 'max_entries', 'cloud_cid', 'strm_directory', 'video_suffixes', 'min_video_mb', 'sidecar_sync', 'strm_cleanup', 'mappings'],
  incr: ['sync_cron', 'life_events', 'life_interval']
};
const P115_NUM = new Set(['share_cleanup_hours','share_cleanup_days','share_sync_interval_hours','request_interval','min_video_mb','life_interval','max_entries','link_cache_minutes','prefetch_episodes','retry_max','retry_cooldown']);
const P115_BOOL = new Set(['strm_keep_suffix','sidecar_sync','strm_cleanup','life_events','allow_cloud_changes']);

let p115Config = null;
let p115ShareRows = [];
let p115MapRows = [];
let p115LoggedIn = false;
let p115SyncRunning = false;
let p115AllowChanges = false;
let p115ActiveTab = 'share';
let p115Offset = 0;
let p115PageSize = 1000;
let p115HasNextPage = false;
let p115RewritePreview = null;
let p115RewriteBusy = false;
let p115RewriteTimer = null;
let p115ShareCleanupEligible = 0;
let p115PickerCid = '0';
let p115PickerPath = [];
let p115PickerInput = null;
let p115CronTimer = null;
let p115LoginTimer = null;
let p115QrRefresh = 0;
let p115QrDevice = '';
const p115Drafts = Object.fromEntries(Object.keys(P115_PAGES).map(key =>
  [key,{dirty:false, edit:0, rev:0, busy:false}]));
const sectionNames = {share:'分享映射',full:'同步目录',incr:'定时监听',account:'账号',strm:'播放策略'};
function syncP115DirtyBar(key, dirty) {
  const host = document.querySelector('[data-config="' + key + '"]');
  if (!host) return;
  host.dataset.dirty = dirty ? 'true' : 'false';
  let bar = host.querySelector(':scope > .p115-dirty-bar');
  if (!dirty) {
    if (bar) bar.remove();
    return;
  }
  if (!bar) {
    bar = document.createElement('div');
    bar.className = 'p115-dirty-bar';
    const txt = document.createElement('span');
    txt.textContent = '有未保存的修改';
    const undo = document.createElement('button');
    undo.type = 'button';
    undo.className = 'btn ghost';
    undo.textContent = '放弃修改';
    undo.onclick = () => discardP115Section(key);
    bar.append(txt, undo);
    host.prepend(bar);
  }
}
async function discardP115Section(key) {
  const d = p115Drafts[key];
  if (!d || d.busy) return;
  d.dirty = false;
  d.edit++;
  syncP115DirtyBar(key, false);
  try {
    await loadP115Config(key);
    toast('已放弃「' + sectionNames[key] + '」未保存的修改', 'info');
  } catch (e) {
    toast('还原失败 · ' + e.message, 'err');
  }
}
function markP115Dirty(key) {
  const draft=p115Drafts[key];
  draft.dirty=true;
  draft.edit++;
  if (key==='strm') p115RewritePreview=null;
  syncP115DirtyBar(key, true);
}
function focusShareRow() {
  document.querySelector('#p115ShareList .p115-share-entry:last-child input')?.focus();
}
async function startShareDraft() {
  await openStrmView('share');
  if (currentView!=='strm' || p115ActiveTab!=='share' || !p115Config) return;
  if (p115ShareRows.at(-1)?.share_code) addP115ShareRow();
  focusShareRow();
}

async function p115Api(path, opts) {
  const isGet = !opts || !opts.method || String(opts.method).toUpperCase() === 'GET';
  for (let attempt = 0; attempt < (isGet ? 2 : 1); attempt++) {
    let res, text;
    try {
      res = await fetch(P115_BASE + path, opts);
      text = await res.text();
    } catch (netErr) {
      if (isGet && attempt === 0) {
        await new Promise((r) => setTimeout(r, 250));
        continue;
      }
      throw netErr;
    }
    if (isGet && attempt === 0 && [500, 502, 503, 504].includes(res.status)) {
      await new Promise((r) => setTimeout(r, 250));
      continue;
    }
    let data = null;
    try { data = text ? JSON.parse(text) : {}; } catch { data = null; }
    if (!res.ok) {
      let raw = data && (data.detail ?? data.message ?? data.error);
      if (Array.isArray(raw)) {
        raw = raw.map((x) => {
          if (!x || typeof x !== 'object') return String(x || '');
          const loc = Array.isArray(x.loc) ? x.loc.filter((k) => k !== 'body' && k !== 'values').join('.') : '';
          return (loc ? (loc + ': ') : '') + (x.msg || x.message || '参数无效');
        }).filter(Boolean).join('；');
      } else if (raw && typeof raw === 'object') {
        raw = raw.message || raw.msg || JSON.stringify(raw);
      }
      const msg = raw || ('HTTP ' + res.status);
      throw new Error(String(msg));
    }
    return data;
  }
}

function p115FmtSpace(n) {
  if (n == null || Number.isNaN(Number(n))) return '—';
  let v = Number(n);
  const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
  let idx = 0;
  while (v >= 1024 && idx < units.length - 1) { v /= 1024; idx++; }
  return v.toFixed(idx >= 3 ? 2 : 1) + ' ' + units[idx];
}

function p115FmtTime(ts) {
  if (!ts) return '—';
  const d = typeof ts === 'number' ? new Date(ts * 1000) : new Date(ts);
  if (Number.isNaN(d.getTime())) return String(ts);
  return d.toLocaleString('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false });
}

function openStrmView(subTab) {
  if (subTab) setStrmTab(subTab,false);
  return showView('strm');
}

function toggleMetrics() {
  const open=elById('p115Deck').classList.toggle('expanded');
  const btn=elById('metricsToggle');
  btn.textContent=open?'收起指标 ▴':'全部指标 ▾';
  btn.setAttribute('aria-expanded',String(open));
}
function setStrmTab(tab,refreshTab=true) {
  p115ActiveTab = tab || 'share';
  const tabs = ['share', 'sync', 'account', 'files', 'logs'];
  for (const t of tabs) {
    const key = t[0].toUpperCase() + t.slice(1);
    const btn = elById('strmTab' + key);
    const pane = elById('p115Pane' + key);
    const active=t===p115ActiveTab;
    btn.classList.toggle('active',active);
    btn.setAttribute('aria-selected',String(active));
    btn.tabIndex=active?0:-1;
    if (active && currentView==='strm') {
      const bar=btn.parentElement;
      bar.scrollLeft=btn.offsetLeft-bar.offsetLeft-(bar.clientWidth-btn.offsetWidth)/2;
    }
    if (pane) pane.hidden = t !== p115ActiveTab;
  }
  const index={share:2,account:0,sync:1,files:3,logs:1}[p115ActiveTab];
  document.querySelectorAll('.cms-kpi').forEach((b,i)=>b.classList.toggle('current',i===index));
  syncPageAction();
  if (!refreshTab || !p115Config) return;
  if (p115ActiveTab==='sync') resolveP115CidPath();
  if (p115ActiveTab==='account') pollP115RewriteStatus(true);
  const read={share:refreshP115ShareStatus,sync:refreshP115Sync,logs:refreshP115Logs}[p115ActiveTab];
  if (read && Date.now()-readings[p115ActiveTab].at>5000) read();
}

function initP115Chips() {
  if (typeof document.querySelectorAll !== 'function') return;
  document.querySelectorAll('.p115-chips').forEach((grp) => {
    grp.querySelectorAll('button').forEach((btn) => {
      if (btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', () => {
        markP115Dirty(grp.closest('[data-config]').dataset.config);
        grp.querySelectorAll('button').forEach((b) => b.classList.remove('active'));
        btn.classList.add('active');
        if (grp.dataset.p115Chip === 'strm_link_format') renderP115Example();
      });
    });
  });
}

function setP115Chip(field, val) {
  const grp = document.querySelector('.p115-chips[data-p115-chip="' + field + '"]');
  if (!grp) return;
  const s = String(val);
  grp.querySelectorAll('button').forEach((b) => b.classList.toggle('active', b.dataset.val === s));
}

function getP115Chip(field) {
  const act = document.querySelector('.p115-chips[data-p115-chip="' + field + '"] button.active');
  return act ? act.dataset.val : '';
}

function applyP115Gates() {
  if (typeof document.querySelectorAll !== 'function') return;
  document.querySelectorAll('.p115-pane button, .p115-pane input, .p115-pane select').forEach(b=>{
    const key=b.closest('[data-config]')?.dataset.config;
    const writing=b.matches('[data-write]') && p115Drafts[key]?.busy;
    if (!p115Config || writing) { b.disabled=true; b.dataset.locked='1'; }
    else if (b.dataset.locked) { delete b.dataset.locked; b.disabled=false; }
  });
  document.querySelectorAll('.p115-need-login').forEach((b) => {
    if (b.id === 'p115BtnFull' || b.id === 'p115BtnIncr') b.disabled = !p115Config || !p115LoggedIn || p115SyncRunning;
    else if (b.id === 'p115RewritePreviewBtn' || b.id === 'p115RewriteApplyBtn') b.disabled = !p115Config || !p115LoggedIn || p115RewriteBusy;
    else if (b.id === 'p115BrowsePrev') b.disabled = !p115Config || !p115LoggedIn || p115Offset <= 0;
    else if (b.id === 'p115BrowseNext') b.disabled = !p115Config || !p115LoggedIn || !p115HasNextPage;
    else b.disabled = !p115Config || !p115LoggedIn;
  });
  const stopBtn = elById('p115BtnStop');
  if (stopBtn) stopBtn.hidden = !p115SyncRunning;
  const warn = elById('p115ShareLoginWarn');
  if (warn) warn.hidden = p115LoggedIn;
  document.querySelectorAll('.p115-mut').forEach((e) => { e.hidden = !p115AllowChanges; });
  const roHint = elById('p115FilesReadOnlyHint');
  if (roHint) roHint.hidden = p115AllowChanges;
  syncPageAction();
}

function parseP115ShareInput(raw) {
  const text = String(raw || '').trim();
  const codeMatch = text.match(/\/s\/([A-Za-z0-9]+)/i) || text.match(/^([A-Za-z0-9]{6,32})$/);
  const pwdMatch = text.match(/[?&](?:password|receive_code|access_code|pwd)=([A-Za-z0-9]{4,8})/i)
    || text.match(/\/s\/[A-Za-z0-9]+#([A-Za-z0-9]{4,8})/i)
    || text.match(/(?:访问码|提取码|密码)[：:\s]*([A-Za-z0-9]{4,8})/i);
  return {
    share_code: codeMatch ? codeMatch[1] : '',
    receive_code: pwdMatch ? pwdMatch[1] : ''
  };
}

function normalizeP115ShareRow(item) {
  const m = item || {};
  const tvDir = String(m.tv_strm_directory || '');
  return {
    name: String(m.name || ''),
    share_code: String(m.share_code || ''),
    receive_code: String(m.receive_code || ''),
    receive_code_set: Boolean(m.receive_code_set || m.receive_code),
    share_cid: String(m.share_cid ?? m.cid ?? '0'),
    strm_directory: String(m.strm_directory || ''),
    tv_strm_directory: tvDir,
    split_tv: Boolean(tvDir)
  };
}

function addP115ShareRow(item, initial=false) {
  if (p115ShareRows.length >= 8) { toast('最多支持 8 条分享映射'); return; }
  if (!initial) markP115Dirty('share');
  p115ShareRows.push(normalizeP115ShareRow(item));
  renderP115Shares();
}

function p115NormPath(p) {
  const s = String(p || '').trim().replace(/\/+$/, '');
  return s.startsWith('/') ? s : '';
}

function p115PathsOverlap(a, b) {
  const pa = p115NormPath(a), pb = p115NormPath(b);
  if (!pa || !pb) return false;
  return pa === pb || pa.startsWith(pb + '/') || pb.startsWith(pa + '/');
}

function p115SafeSubdirName(raw, fallback) {
  const cleaned = String(raw || '')
    .replace(/[\\/:*?"<>|\x00-\x1f]+/g, ' ')
    .replace(/\.\.+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .replace(/^\.+|\.+$/g, '')
    .slice(0, 48);
  return cleaned || fallback;
}

function p115OwnStrmRoots() {
  const roots = [];
  for (const m of p115MapRows) {
    const r = p115NormPath(m.dir);
    if (r) roots.push(r);
  }
  if (!roots.length) {
    const cur = p115NormPath(elById('p115StrmDir')?.value || '');
    const saved = p115NormPath(p115Config?.values?.strm_directory || '');
    if (cur) roots.push(cur);
    if (saved && saved !== cur) roots.push(saved);
  }
  return roots;
}

function p115LibraryRootOptions(checkOwnOverlap = false) {
  const libs = Array.isArray(state?.libraries) ? state.libraries : [];
  const ownRoots = checkOwnOverlap ? p115OwnStrmRoots() : [];
  const kindLabel = { movie: '电影', tv: '剧集', video: '视频' };
  const opts = [];
  for (const lb of libs) {
    const rawPaths = [];
    if (lb.primary_root) rawPaths.push(lb.primary_root);
    for (const p of (lb.root_paths || [])) rawPaths.push(p);
    const seen = new Set();
    const roots = [];
    for (const p of rawPaths) {
      const np = p115NormPath(p);
      if (np && !seen.has(np)) { seen.add(np); roots.push(np); }
    }
    const baseName = String(lb.name || ('媒体库 #' + lb.id));
    const kind = kindLabel[lb.kind] || '';
    for (const root of roots) {
      const overlapsOwn = ownRoots.some((o) => p115PathsOverlap(root, o));
      opts.push({
        libraryId: lb.id,
        name: baseName,
        kind,
        root,
        overlapsOwn,
        label: baseName + (kind ? '（' + kind + '）' : '') + ' · ' + root + (overlapsOwn ? ' [与自有库 STRM 重叠]' : ''),
      });
    }
  }
  return opts;
}

function p115MatchLibraryRoot(dirPath, options) {
  const target = p115NormPath(dirPath);
  if (!target) return '';
  let best = '';
  for (const opt of options) {
    if (target === opt.root || target.startsWith(opt.root + '/')) {
      if (opt.root.length > best.length) best = opt.root;
    }
  }
  return best;
}

function populateP115LibSelect(sel, options, currentRoot, placeholder) {
  if (!sel) return;
  sel.replaceChildren();
  const def = document.createElement('option');
  def.value = '';
  def.textContent = options.length ? placeholder : '暂无可选影视库（可手工填写路径）';
  sel.append(def);
  for (const opt of options) {
    const o = document.createElement('option');
    o.value = opt.root;
    o.textContent = opt.label;
    sel.append(o);
  }
  sel.value = currentRoot && options.some((o) => o.root === currentRoot) ? currentRoot : '';
}

function applyP115SingleLibRoot(root) {
  const dirEl = elById('p115StrmDir');
  if (!dirEl || !root) return;
  dirEl.value = p115NormPath(root) + '/115-strm';
  dirEl.dispatchEvent(new Event('input', { bubbles: true }));
}

function refreshP115LibraryPickers() {
  const singleSel = elById('p115OwnLibSelect');
  if (singleSel) {
    const opts = p115LibraryRootOptions(false);
    const cur = p115MatchLibraryRoot(elById('p115StrmDir')?.value || '', opts);
    populateP115LibSelect(singleSel, opts, cur, '从现有影视库选择（自动生成目录）');
  }
  if (elById('p115ShareList') && p115ShareRows.length) renderP115Shares();
  if (elById('p115MapList') && p115MapRows.length) renderP115Mappings();
}

function renderP115Shares() {
  const box = elById('p115ShareList');
  if (!box) return;
  box.replaceChildren();
  const libOpts = p115LibraryRootOptions(true);
  const ownRoots = p115OwnStrmRoots();
  p115ShareRows.forEach((m, idx) => {
    const row = document.createElement('div');
    row.className = 'p115-share-entry';
    const libSel = document.createElement('select');
    libSel.setAttribute('aria-label', '选择目标影视库');
    const dirInput = document.createElement('input');
    dirInput.placeholder = '选左侧影视库自动生成，或手填独立子目录';
    dirInput.value = m.strm_directory;
    const warnEl = document.createElement('p');
    warnEl.className = 'p115-lib-warn';
    warnEl.hidden = true;

    const refreshWarn = () => {
      const cur = p115NormPath(m.strm_directory);
      const hitOwn = cur && p115OwnStrmRoots().some((o) => p115PathsOverlap(cur, o));
      if (hitOwn) {
        warnEl.textContent = '提示：当前目录与自有库 STRM 目录重叠，保存会被拦截；建议先为该影视库追加独立根目录，或改选其他影视库。';
        warnEl.hidden = false;
      } else {
        warnEl.hidden = true;
      }
    };
    const buildAutoDir = (root) => {
      const base = p115NormPath(root);
      if (!base) return '';
      const fallback = m.share_code ? ('115分享-' + m.share_code.slice(0, 8)) : ('115分享-' + (idx + 1));
      const sub = p115SafeSubdirName(m.name, fallback);
      return base + '/' + sub;
    };
    const matchedRoot = m._selectedRoot || p115MatchLibraryRoot(m.strm_directory, libOpts);
    populateP115LibSelect(libSel, libOpts, matchedRoot, '选择现有影视库（自动生成目录）');
    libSel.onchange = () => {
      const chosen = libSel.value;
      m._selectedRoot = chosen;
      if (!chosen) { m._autoDir = false; return; }
      m._autoDir = true;
      m.strm_directory = buildAutoDir(chosen);
      dirInput.value = m.strm_directory;
      markP115Dirty('share');
      refreshWarn();
    };
    dirInput.oninput = () => {
      m.strm_directory = dirInput.value.trim();
      m._autoDir = false;
      const matched = p115MatchLibraryRoot(m.strm_directory, libOpts);
      m._selectedRoot = matched;
      libSel.value = matched;
      refreshWarn();
    };
    const syncAutoDirIfNeeded = () => {
      if (m._autoDir && m._selectedRoot) {
        m.strm_directory = buildAutoDir(m._selectedRoot);
        dirInput.value = m.strm_directory;
        refreshWarn();
      }
    };

    const urlInput = document.createElement('input');
    urlInput.placeholder = '粘贴 115 分享链接或分享码（自动提取访问码）';
    urlInput.value = m.share_code;
    urlInput.oninput = () => {
      const parsed = parseP115ShareInput(urlInput.value);
      if (parsed.share_code && urlInput.value.includes('/s/')) {
        urlInput.value = parsed.share_code;
      }
      m.share_code = parsed.share_code || urlInput.value.trim();
      if (parsed.receive_code) {
        m.receive_code = parsed.receive_code;
        m.receive_code_set = true;
        pwdInput.value = parsed.receive_code;
      }
      syncAutoDirIfNeeded();
    };
    const pwdInput = document.createElement('input');
    pwdInput.type = 'password';
    pwdInput.autocomplete = 'off';
    pwdInput.placeholder = m.receive_code_set && !m.receive_code ? '已保存（留空不变）' : '提取码（4位）';
    pwdInput.value = m.receive_code;
    pwdInput.oninput = () => { m.receive_code = pwdInput.value.trim(); };

    const nameInput = document.createElement('input');
    nameInput.placeholder = '映射名称（如：4K 电影分享，自动用作子目录名）';
    nameInput.value = m.name;
    nameInput.oninput = () => { m.name = nameInput.value.trim(); syncAutoDirIfNeeded(); };

    const cidInput = document.createElement('input');
    cidInput.placeholder = '分享子目录 CID（0 = 顶层）';
    cidInput.value = m.share_cid;
    cidInput.oninput = () => { m.share_cid = cidInput.value.trim() || '0'; };

    const dirRow = document.createElement('div');
    dirRow.className = 'p115-lib-dir-row';
    dirRow.append(libSel, dirInput);

    // Optional movie/TV split routing
    const splitToggleRow = document.createElement('label');
    splitToggleRow.className = 'p115-split-toggle';
    const splitChk = document.createElement('input');
    splitChk.type = 'checkbox';
    splitChk.checked = Boolean(m.split_tv || m.tv_strm_directory);
    const splitTxt = document.createElement('span');
    splitTxt.textContent = '按电影 / 剧集自动分流落盘（带季集号或季目录的剧集与字幕自动落入下方剧集库目录）';
    splitToggleRow.append(splitChk, splitTxt);

    const tvLibOpts = [
      ...libOpts.filter((o) => o.kind === '剧集'),
      ...libOpts.filter((o) => o.kind !== '剧集')
    ];
    const tvLibSel = document.createElement('select');
    tvLibSel.setAttribute('aria-label', '选择剧集分流目标影视库');
    const tvDirInput = document.createElement('input');
    tvDirInput.placeholder = '选左侧剧集库自动生成，或手填独立剧集子目录';
    tvDirInput.value = m.tv_strm_directory || '';
    const tvDirRow = document.createElement('div');
    tvDirRow.className = 'p115-lib-dir-row p115-tv-split-row';
    tvDirRow.hidden = !splitChk.checked;
    tvDirRow.append(tvLibSel, tvDirInput);

    const refreshTvWarn = () => {
      refreshWarn();
      if (!warnEl.hidden) return;
      if (!splitChk.checked) return;
      const tvCur = p115NormPath(m.tv_strm_directory);
      const mainCur = p115NormPath(m.strm_directory);
      if (tvCur && mainCur && p115PathsOverlap(tvCur, mainCur)) {
        warnEl.textContent = '提示：剧集分流目录不能与主电影目录相同或嵌套，请分别挂到不同子目录。';
        warnEl.hidden = false;
      } else if (tvCur && p115OwnStrmRoots().some((o) => p115PathsOverlap(tvCur, o))) {
        warnEl.textContent = '提示：剧集分流目录与自有库 STRM 目录重叠，保存会被拦截。';
        warnEl.hidden = false;
      }
    };
    const matchedTvRoot = m._selectedTvRoot || p115MatchLibraryRoot(m.tv_strm_directory, tvLibOpts);
    populateP115LibSelect(tvLibSel, tvLibOpts, matchedTvRoot, '选择剧集目标影视库（自动生成分流目录）');
    splitChk.onchange = () => {
      m.split_tv = splitChk.checked;
      tvDirRow.hidden = !splitChk.checked;
      if (!splitChk.checked) {
        m.tv_strm_directory = '';
        m._selectedTvRoot = '';
        m._autoTvDir = false;
        tvDirInput.value = '';
        tvLibSel.value = '';
      }
      markP115Dirty('share');
      refreshTvWarn();
    };
    tvLibSel.onchange = () => {
      const chosen = tvLibSel.value;
      m._selectedTvRoot = chosen;
      if (!chosen) { m._autoTvDir = false; return; }
      m._autoTvDir = true;
      m.tv_strm_directory = buildAutoDir(chosen);
      tvDirInput.value = m.tv_strm_directory;
      markP115Dirty('share');
      refreshTvWarn();
    };
    tvDirInput.oninput = () => {
      m.tv_strm_directory = tvDirInput.value.trim();
      m._autoTvDir = false;
      const matched = p115MatchLibraryRoot(m.tv_strm_directory, tvLibOpts);
      m._selectedTvRoot = matched;
      tvLibSel.value = matched;
      markP115Dirty('share');
      refreshTvWarn();
    };
    const origSyncAuto = syncAutoDirIfNeeded;
    const syncBothAutoDirs = () => {
      origSyncAuto();
      if (splitChk.checked && m._autoTvDir && m._selectedTvRoot) {
        m.tv_strm_directory = buildAutoDir(m._selectedTvRoot);
        tvDirInput.value = m.tv_strm_directory;
      }
      refreshTvWarn();
    };
    nameInput.oninput = () => { m.name = nameInput.value.trim(); syncBothAutoDirs(); };
    refreshTvWarn();

    const ctrl = document.createElement('div');
    ctrl.className = 'ctrl-row';
    const prevBtn = document.createElement('button');
    prevBtn.type = 'button';
    prevBtn.className = 'btn ghost p115-need-login';
    prevBtn.textContent = '预览分享';
    const note = document.createElement('span');
    note.className = 'hint';
    note.style.margin = '0';
    const picks = document.createElement('div');
    picks.className = 'p115-folder-picks';
    picks.hidden = true;
    prevBtn.onclick = async () => {
      if (!m.share_code) { note.textContent = '请先填写分享链接或分享码'; return; }
      prevBtn.disabled = true;
      note.textContent = '正在预览分享目录…';
      picks.replaceChildren();
      picks.hidden = true;
      try {
        const res = await p115Api('/share/preview', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            share_url: m.share_code,
            receive_code: m.receive_code || (m.receive_code_set ? '****' : ''),
            share_cid: m.share_cid || '0'
          })
        });
        const total = Number(res.total ?? res.count ?? (res.items ? res.items.length : 0));
        const files = Number(res.sample_files ?? res.file_count ?? res.files ?? 0);
        const dirs = Number(res.sample_folders ?? res.dir_count ?? res.dirs ?? (res.folders ? res.folders.length : 0));
        const folders = Array.isArray(res.folders) ? res.folders : [];
        note.textContent = `共 ${total} 项，抽样 ${files} 个文件、${dirs} 个目录` + (folders.length ? '（点击下方子目录一键填入 CID）' : '');
        if (folders.length) {
          for (const folder of folders.slice(0, 16)) {
            const pill = document.createElement('button');
            pill.type = 'button';
            pill.className = 'p115-folder-pill';
            pill.textContent = `${folder.name} (${folder.cid})`;
            pill.onclick = () => {
              m.share_cid = String(folder.cid || '0');
              cidInput.value = m.share_cid;
              markP115Dirty('share');
              toast('已填入分享子目录 CID：' + folder.name + ' (' + m.share_cid + ')');
            };
            picks.append(pill);
          }
          picks.hidden = false;
        }
      } catch (e) {
        note.textContent = '预览失败：' + e.message;
      } finally {
        prevBtn.disabled = !p115LoggedIn;
      }
    };
    const delBtn = document.createElement('button');
    delBtn.type = 'button';
    delBtn.className = 'btn danger';
    delBtn.textContent = '移除映射';
    delBtn.onclick = () => {
      markP115Dirty('share');
      p115ShareRows.splice(idx, 1);
      if (!p115ShareRows.length) addP115ShareRow();
      else renderP115Shares();
    };
    ctrl.append(prevBtn, delBtn, note);
    row.append(urlInput, pwdInput, nameInput, cidInput, dirRow, splitToggleRow, tvDirRow, warnEl, ctrl, picks);
    box.append(row);
  });
  applyP115Gates();
}

function addP115MappingRow(name, cid, dir) {
  if (p115MapRows.length >= 8) { toast('最多 8 条映射'); return; }
  markP115Dirty('full');
  p115MapRows.push({ name: name || '', cid: cid || '', dir: dir || '' });
  renderP115Mappings();
}

let p115PickerCallback = null;
let p115PlayStats = null;

async function resetP115Mappings() {
  if (p115MapRows.length && !await uiConfirm('清空多目录映射，改回单目录配置？', { title: '清空多目录映射', danger: true })) return;
  markP115Dirty('full');
  p115MapRows = [];
  renderP115Mappings();
}

function renderP115Mappings() {
  const box = elById('p115MapList');
  if (!box) return;
  box.replaceChildren();
  const libOpts = p115LibraryRootOptions(false);
  p115MapRows.forEach((m, i) => {
    const row = document.createElement('div');
    row.className = 'p115-map-row';
    const libSel = document.createElement('select');
    libSel.setAttribute('aria-label', '选择目标影视库');
    const dirIn = document.createElement('input');
    dirIn.placeholder = '选左侧影视库自动生成，或手填本地 STRM 目录';
    dirIn.value = m.dir;
    const matchedRoot = m._selectedRoot || p115MatchLibraryRoot(m.dir, libOpts);
    populateP115LibSelect(libSel, libOpts, matchedRoot, '选择现有影视库（自动生成目录）');
    const buildOwnDir = (root) => {
      const base = p115NormPath(root);
      if (!base) return '';
      return base + '/' + p115SafeSubdirName(m.name, '115-strm-' + (i + 1));
    };
    libSel.onchange = () => {
      const chosen = libSel.value;
      m._selectedRoot = chosen;
      if (!chosen) { m._autoDir = false; return; }
      m._autoDir = true;
      m.dir = buildOwnDir(chosen);
      dirIn.value = m.dir;
      markP115Dirty('full');
    };
    dirIn.oninput = () => {
      m.dir = dirIn.value.trim();
      m._autoDir = false;
      const matched = p115MatchLibraryRoot(m.dir, libOpts);
      m._selectedRoot = matched;
      libSel.value = matched;
    };
    const nameIn = document.createElement('input');
    nameIn.placeholder = '名称（如：电影）';
    nameIn.value = m.name;
    nameIn.oninput = () => {
      m.name = nameIn.value;
      if (m._autoDir && m._selectedRoot) {
        m.dir = buildOwnDir(m._selectedRoot);
        dirIn.value = m.dir;
      }
    };
    const cidIn = document.createElement('input');
    cidIn.placeholder = '115 目录 CID';
    cidIn.value = m.cid;
    cidIn.oninput = () => { m.cid = cidIn.value.trim(); };
    const dirRow = document.createElement('div');
    dirRow.className = 'p115-lib-dir-row';
    dirRow.append(libSel, dirIn);
    const ctrl = document.createElement('div');
    ctrl.className = 'ctrl-row';
    const pick = document.createElement('button');
    pick.type = 'button';
    pick.className = 'btn ghost p115-need-login';
    pick.textContent = '选择 115 目录';
    pick.onclick = () => openP115PickerFor(cidIn);
    const del = document.createElement('button');
    del.type = 'button';
    del.className = 'btn danger';
    del.textContent = '删除';
    del.onclick = () => { markP115Dirty('full'); p115MapRows.splice(i, 1); renderP115Mappings(); };
    ctrl.append(pick, del);
    row.append(nameIn, cidIn, dirRow, ctrl);
    box.append(row);
  });
  applyP115Gates();
}

function renderP115Example() {
  const ex = elById('p115StrmExample');
  if (!ex || !p115Config) return;
  let raw = p115Config.sample_play_url || '';
  if (!raw) { ex.value = ''; return; }
  const custom = (elById('p115StrmBaseUrl')?.value || '').trim().replace(/\/+$/, '');
  if (custom) {
    try { const u = new URL(raw), c = new URL(custom); raw = c.origin + u.pathname + (u.search || ''); } catch {}
  }
  raw = raw.replace('/play/EXAMPLE', '/play/abchrb6gnrw0hhh80');
  if (getP115Chip('strm_link_format') === 'pick_code_name') raw += '?/' + encodeURIComponent('示例影片.2026.1080p.mkv');
  ex.value = raw;
}

async function copyP115Example() {
  const ex = elById('p115StrmExample');
  const val = (ex?.value || '').trim();
  if (!val) { toast('暂无可复制的示例地址', 'warn'); return; }
  let copied = false;
  try {
    if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
      await navigator.clipboard.writeText(val);
      copied = true;
    }
  } catch {}
  if (!copied && ex) {
    try {
      ex.focus();
      ex.select();
      copied = Boolean(document.execCommand && document.execCommand('copy'));
    } catch {}
  }
  if (copied) toast('STRM 示例地址已复制', 'ok');
  else toast('已选中示例地址，请按 Ctrl/Cmd+C 复制', 'info');
}

function updateP115HeaderAndKpi(acc, sync, share) {
  if (acc) {
    const p115Pill = elById('cmsP115Light');
    if (p115Pill) {
      p115Pill.textContent = '115 · '+(acc.error?'验证失败':acc.logged_in?'在线':'未登录');
      p115Pill.classList.toggle('live', Boolean(acc.logged_in && !acc.error));
      p115Pill.classList.toggle('failed', Boolean(!acc.logged_in || acc.error));
    }
    const badge = elById('p115KpiAccBadge');
    const val = elById('p115KpiAccVal');
    const sub = elById('p115KpiAccSub');
    if (badge) badge.textContent = acc.error?'验证失败':acc.logged_in?'在线':'未登录';
    if (val) val.textContent = acc.space_total != null ? '已用 '+p115FmtSpace(acc.space_used)+' / '+p115FmtSpace(acc.space_total) : acc.logged_in?'账号与容量':'请先扫码登录';
    if (sub) sub.textContent = acc.space_free!=null?'剩余 '+p115FmtSpace(acc.space_free):'管理登录与风控';
  }
  if (sync) {
    elById('startSync').textContent='STRM · '+(P115_STATE_NAMES[sync.state] || '待检测');
    const sb = elById('p115KpiSyncBadge');
    const sv = elById('p115KpiSyncVal');
    const ss = elById('p115KpiSyncSub');
    const syncKpi = sb ? sb.closest('.cms-kpi') : null;
    if (syncKpi) syncKpi.classList.toggle('is-running', sync.state === 'running');
    if (sb) sb.textContent = P115_STATE_NAMES[sync.state] || sync.state || '空闲';
    if (sv) sv.textContent = sync.state === 'running' ? ('扫描 ' + (sync.seen || 0)) : ('写入 ' + (sync.written || 0) + ' · 未变 ' + (sync.unchanged || 0));
    if (ss) {
      ss.textContent = sync.state === 'running'
        ? ((sync.running_for ? ('已运行 ' + Number(sync.running_for) + 's · ') : '') + '上次：' + p115FmtTime(sync.synced_at))
        : ('上次：' + p115FmtTime(sync.synced_at) + (sync.mapping_count > 1 ? (' · ' + sync.mapping_count + ' 个映射') : ''));
    }
  }
  if (share) {
    const maps = share.mappings || [];
    const totalStrm = maps.reduce((a, m) => a + Number(m.strm_count || 0), 0);
    const totalCached = Number(share.received_count || 0);
    const shareRunning = Boolean(share.last_sync && share.last_sync.state === 'running');
    const sp = elById('cmsShareLight');
    if (sp) {
      sp.textContent = shareRunning
        ? ('分享直连 · 同步中')
        : ('分享直连 · ' + maps.length + ' 源' + (totalStrm ? (' / ' + totalStrm + ' STRM') : ''));
      sp.classList.toggle('live', maps.length > 0 || shareRunning);
    }
    const shb = elById('p115KpiShareBadge');
    const shv = elById('p115KpiShareVal');
    const shs = elById('p115KpiShareSub');
    const shareKpi = shb ? shb.closest('.cms-kpi') : null;
    if (shareKpi) shareKpi.classList.toggle('is-running', shareRunning);
    if (shb) shb.textContent = shareRunning ? '同步中' : (share.share_sync_interval_hours ? ('每 ' + share.share_sync_interval_hours + 'h') : '手动');
    if (shv) shv.textContent = shareRunning
      ? ('正在同步 · ' + (share.last_sync.current_mapping || '分享'))
      : (maps.length + ' 个分享 · ' + totalStrm + ' STRM');
    if (shs) {
      if (shareRunning) {
        const ls = share.last_sync || {};
        const dTotal = Number(ls.dirs_total || 0);
        const dDone = Number(ls.dirs_done || 0);
        shs.textContent = dTotal > 1
          ? ('目录 ' + dDone + '/' + dTotal + ' · 视频 ' + Number(ls.walk_videos || 0))
          : ('已发现 ' + Number(ls.walk_seen || 0) + ' 项 · 视频 ' + Number(ls.walk_videos || 0));
      } else {
        shs.textContent = '已点播缓存 ' + totalCached + ' 个视频';
      }
    }
  }
  if (p115Config && p115Config.values) {
    const v = p115Config.values;
    const pb = elById('p115KpiPlayBadge');
    const pv = elById('p115KpiPlayVal');
    const ps = elById('p115KpiPlaySub');
    if (pb) pb.textContent = v.play_mode === 'proxy' ? '中转' : '302';
    if (pv) pv.textContent = v.play_mode === 'proxy' ? '服务器中转' : '302 直连';
    const st = p115PlayStats;
    const totalPlay = st ? Number(st.total || 0) : 0;
    const hits = st ? Number(st.cache_hits || 0) : 0;
    const misses = st ? Number(st.cache_misses || 0) : 0;
    const hitRate = (hits + misses) > 0 ? Math.round(hits / (hits + misses) * 100) : null;
    if (ps) {
      ps.textContent = totalPlay > 0
        ? ('播放 ' + totalPlay + ' 次' + (hitRate != null ? (' · 缓存命中 ' + hitRate + '%') : '') + (Number(st.compat_hits || 0) ? (' · 兼容路由 ' + Number(st.compat_hits)) : ''))
        : ('预取 ' + (v.prefetch_episodes ?? 0) + ' 集 · 缓存 ' + (v.link_cache_minutes ?? 10) + ' 分钟');
    }
    const bar = elById('p115PlayStatsBar');
    if (bar) {
      if (st) {
        const parts = [
          '累计播放 ' + totalPlay + ' 次（302 直连 ' + Number(st.direct_302 || 0) + ' · 中转 ' + Number(st.proxy || 0) + '）',
          hitRate != null ? ('直链缓存命中率 ' + hitRate + '%') : '尚无直链缓存样本',
          '旧兼容路由命中 ' + Number(st.compat_hits || 0) + ' 次',
        ];
        if (Number(st.errors || 0) > 0) parts.push('失败 ' + Number(st.errors) + ' 次');
        bar.textContent = parts.join(' · ');
        bar.hidden = false;
      } else {
        bar.hidden = true;
      }
    }
  }
}

const statusNames={account:'账号',sync:'同步',share:'分享',logs:'日志'};
const validReading={
  account:data=>typeof data.logged_in==='boolean',
  sync:data=>typeof data.state==='string',
  share:data=>Array.isArray(data.mappings),
  logs:data=>Array.isArray(data.events) && Array.isArray(data.history)
};
const readings=Object.fromEntries(Object.keys(statusNames).map(key=>[key,{rev:0,at:0,failed:false}]));
function renderReadings() {
  const out=elById('p115Updates');
  renderAttention();
  const items=Object.values(readings);
  const times=items.map(x=>x.at).filter(Boolean);
  const busy=items.some(x=>x.pending);
  out.textContent=(busy?'更新中… ':'')+(times.length?'最近更新 '+fmtTime(Math.max(...times)/1000):'正在读取运行状态');
  const retry={account:()=>refreshP115Account(false),share:refreshP115ShareStatus,sync:refreshP115Sync,logs:refreshP115Logs};
  for (const [key,r] of Object.entries(readings)) {
    if (!r.failed) continue;
    const button=document.createElement('button');
    button.className='btn'; button.disabled=!!r.pending;
    button.textContent=statusNames[key]+'读取失败'+(r.at?' · 上次成功 '+fmtTime(r.at/1000):'')+' · 重试';
    button.onclick=retry[key]; out.append(button);
  }
}
function readP115Status(key,path,render,force=false) {
  const r=readings[key];
  if (r.pending && !force) return r.pending;
  const token=++r.rev;
  r.pending=(async()=>{
    try {
      const data=await p115Api(path);
      if (token!==r.rev) return false;
      if (!data || data.ok===false || !validReading[key](data)) throw Error('状态不可用');
      render(data);
      if (key==='account' && data.error) throw Error('验证失败');
      r.at=Date.now(); r.failed=false;
      return true;
    } catch {
      if (token===r.rev) {
        r.failed=true;
        if (key==='account') {
          p115LoggedIn=false; applyP115Gates();
          elById('cmsP115Light').textContent='115 · 检测失败';
          elById('cmsP115Light').className='capsule failed';
          elById('p115KpiAccBadge').textContent='待重试';
        }
        if (key==='sync') elById('startSync').textContent='STRM · 读取失败';
        if (!r.at && key==='share') elById('p115ShareStatus').textContent='分享状态读取失败';
        if (!r.at && key==='sync') elById('p115SyncStatusBox').textContent='同步状态读取失败';
      }
      return false;
    } finally {
      if (token===r.rev) { r.pending=null; renderReadings(); }
    }
  })();
  renderReadings();
  return r.pending;
}
let p115SharePollTimer = null;
let p115ShareWasRunning = false;

const P115_SHARE_PHASES = {
  walking: '遍历分享目录',
  writing_sidecars: '同步外挂字幕',
  writing_strm: '写入 STRM',
  scanning: '触发媒体库扫描',
  completed: '已完成',
  cancelled: '已停止',
  failed: '同步失败',
};

function p115FmtDur(sec) {
  const s = Math.max(0, Math.floor(Number(sec || 0)));
  if (s < 60) return s + '秒';
  const m = Math.floor(s / 60);
  const rem = s % 60;
  if (m < 60) return m + '分' + (rem ? (rem + '秒') : '');
  const h = Math.floor(m / 60);
  return h + '小时' + (m % 60) + '分';
}

function stopP115SharePoll() {
  if (p115SharePollTimer) {
    clearInterval(p115SharePollTimer);
    p115SharePollTimer = null;
  }
}

function startP115SharePoll() {
  if (p115SharePollTimer) return;
  p115SharePollTimer = setInterval(() => {
    refreshP115ShareStatus();
  }, 2500);
}

function renderP115ShareLive(r) {
  const box = elById('p115ShareLiveBox');
  const titleEl = elById('p115ShareLiveTitle');
  const pctEl = elById('p115ShareLivePct');
  const barEl = elById('p115ShareLiveBar');
  const metaEl = elById('p115ShareLiveMeta');
  const stopBtn = elById('p115ShareStopBtn');
  const syncBtn = elById('p115ShareSyncBtn');
  const running = Boolean(r && r.state === 'running');
  if (stopBtn) {
    stopBtn.hidden = !running;
    if (running) stopBtn.disabled = false;
  }
  if (syncBtn) syncBtn.disabled = !p115LoggedIn || running;
  if (box) box.hidden = !running;
  if (!running) {
    if (p115ShareWasRunning) {
      p115ShareWasRunning = false;
      stopP115SharePoll();
      const fb = elById('p115ShareFeedback');
      if (r && r.state === 'completed') {
        const scanNote = Number(r.scan_triggered || 0) > 0 ? ('，已触发媒体库扫描 ' + Number(r.scan_triggered) + ' 项') : '';
        const scanFail = Number(r.scan_failures || 0) > 0 ? ('（扫库失败 ' + Number(r.scan_failures) + '）') : '';
        const durNote = r.elapsed_sec ? ('，耗时 ' + p115FmtDur(r.elapsed_sec)) : '';
        if (fb) fb.textContent = '分享同步完成：写入 ' + (r.written || 0) + '，未变 ' + (r.unchanged || 0) + '，跳过 ' + (r.skipped || 0) + scanNote + scanFail + durNote;
        toast('分享同步完成 · 写入 ' + (r.written || 0) + ' 个 STRM', 'ok');
      } else if (r && r.state === 'cancelled') {
        if (fb) fb.textContent = '分享同步已停止，已写入的 STRM 保留。';
        toast('分享同步已停止', 'warn');
      } else if (r && r.state === 'failed') {
        if (fb) fb.textContent = '分享同步失败：' + (r.error || '请检查登录与网络');
        toast('分享同步失败', 'err');
      }
    }
    return;
  }
  p115ShareWasRunning = true;
  startP115SharePoll();
  const phase = String(r.phase || 'walking');
  const phaseLabel = P115_SHARE_PHASES[phase] || '同步中';
  const curName = r.current_mapping || '分享';
  const qTotal = Number(r.queue_total || 0);
  const qIdx = Number(r.queue_index || 0);
  const qPrefix = qTotal > 1 && qIdx > 0 ? ('[' + qIdx + '/' + qTotal + '] ') : '';
  let pct = 0;
  let pctText = '进行中';
  if (phase === 'walking') {
    const dt = Number(r.dirs_total || 0);
    const dd = Number(r.dirs_done || 0);
    if (dt > 1) {
      pct = Math.max(2, Math.min(99, Math.round(dd / dt * 100)));
      pctText = pct + '%';
    } else {
      pct = 12;
      pctText = '遍历中';
    }
  } else if (phase === 'writing_sidecars' || phase === 'writing_strm') {
    const wt = Number(r.write_total || 0);
    const wd = Number(r.write_done || 0);
    if (wt > 0) {
      pct = Math.max(2, Math.min(99, Math.round(wd / wt * 100)));
      pctText = pct + '%';
    } else {
      pct = 50;
    }
  } else if (phase === 'scanning') {
    pct = 99;
    pctText = '99%';
  }
  if (titleEl) titleEl.textContent = qPrefix + phaseLabel + ' · ' + curName;
  if (pctEl) pctEl.textContent = pctText;
  if (barEl) barEl.style.width = pct + '%';
  if (metaEl) {
    const parts = [];
    if (phase === 'walking') {
      const dt = Number(r.dirs_total || 0);
      const dd = Number(r.dirs_done || 0);
      parts.push('目录 ' + dd + (dt > 0 ? (' / ' + dt) : ''));
      parts.push('发现 ' + Number(r.walk_seen || 0) + ' 项（视频 ' + Number(r.walk_videos || 0) + ' · 字幕 ' + Number(r.walk_sidecars || 0) + '）');
    } else if (phase === 'writing_sidecars' || phase === 'writing_strm') {
      parts.push('落盘进度 ' + Number(r.write_done || 0) + ' / ' + Number(r.write_total || 0));
    } else if (phase === 'scanning') {
      parts.push('正在通知 MovieClaw 定向扫库…');
    }
    const elapsed = Number(r.running_for ?? r.elapsed_sec ?? 0);
    if (elapsed > 0) parts.push('已用 ' + p115FmtDur(elapsed));
    metaEl.textContent = parts.join(' · ');
  }
}

function p115ShareRowSyncLabel(m, shareRunning, r) {
  const isCurrent = Boolean(shareRunning && r && m.name && r.current_mapping === m.name);
  if (isCurrent) {
    const phase = String(r.phase || 'walking');
    if (phase === 'walking') {
      const dt = Number(r.dirs_total || 0), dd = Number(r.dirs_done || 0);
      if (dt > 1) return '同步中 ' + Math.max(2, Math.min(99, Math.round(dd / dt * 100))) + '%';
      return '同步中（遍历）';
    }
    if (phase === 'writing_sidecars' || phase === 'writing_strm') {
      const wt = Number(r.write_total || 0), wd = Number(r.write_done || 0);
      if (wt > 0) return '同步中 ' + Math.max(2, Math.min(99, Math.round(wd / wt * 100))) + '%';
      return '同步中（落盘）';
    }
    if (phase === 'scanning') return '同步中 99%（扫库）';
    return '同步中';
  }
  const ms = m.last_sync;
  if (ms && ms.started_at) {
    if (ms.state === 'failed' || ms.error) return '上次同步失败';
    if (ms.state === 'cancelled') return '上次已停止';
    return '同步 100%';
  }
  return Number(m.strm_count || 0) > 0 ? '已落盘' : '未同步';
}

function refreshP115ShareStatus() {
  const statusEl=elById('p115ShareStatus');
  return readP115Status('share','/share/status',d=>{
    updateP115HeaderAndKpi(null, null, d);
    const sched = elById('p115ShareSchedule');
    if (sched) {
      const h = d.share_sync_interval_hours;
      sched.textContent = (h ? ('每 ' + h + ' 小时自动同步') : '仅手动同步') + (d.last_auto_sync ? (' · 上次定时 ' + p115FmtTime(d.last_auto_sync)) : '');
    }
    const r = d.last_sync || {};
    const shareRunning = r.state === 'running';
    const box = elById('p115ShareSummary');
    if (box) {
      box.replaceChildren();
      for (const m of (d.mappings || [])) {
        const row = document.createElement('div');
        row.className = 'p115-share-counts';
        const head = document.createElement('div');
        head.className = 'p115-share-counts-head';
        const title = document.createElement('b');
        title.textContent = m.name || m.strm_directory || m.share_code || '未命名分享';
        const right = document.createElement('div');
        right.className = 'actions';
        right.style.gap = '8px';
        const cnt = document.createElement('span');
        const cachedN = Number(m.cached_count || 0);
        const syncProg = p115ShareRowSyncLabel(m, shareRunning, r);
        cnt.textContent = 'STRM ' + Number(m.strm_count || 0) + ' · ' + syncProg + ' · 已点播缓存 ' + cachedN + ' 个';
        right.append(cnt);
        if (m.name) {
          const oneBtn = document.createElement('button');
          oneBtn.type = 'button';
          oneBtn.className = 'btn ghost p115-need-login p115-share-sync-one';
          oneBtn.textContent = (shareRunning && r.current_mapping === m.name) ? '同步中…' : '同步此条';
          oneBtn.disabled = !p115LoggedIn || shareRunning;
          oneBtn.onclick = () => runP115SingleShareSync(m.name, oneBtn);
          right.append(oneBtn);
        }
        head.append(title, right);
        const note = document.createElement('div');
        note.className = 'hint';
        const ms = m.last_sync;
        const durText = ms && ms.elapsed_sec ? (' · 耗时 ' + p115FmtDur(ms.elapsed_sec)) : '';
        if (shareRunning && m.name && r.current_mapping === m.name) {
          const phaseLabel = P115_SHARE_PHASES[String(r.phase || 'walking')] || '同步中';
          const dt = Number(r.dirs_total || 0), dd = Number(r.dirs_done || 0);
          const wt = Number(r.write_total || 0), wd = Number(r.write_done || 0);
          const progDetail = wt > 0
            ? ('落盘 ' + wd + '/' + wt)
            : (dt > 0 ? ('目录 ' + dd + '/' + dt + ' · 视频 ' + Number(r.walk_videos || 0)) : ('已扫描 ' + Number(r.walk_seen || 0) + ' 项'));
          note.textContent = '正在同步（' + phaseLabel + ' · ' + progDetail + '）';
        } else {
          note.textContent = ms && ms.started_at
            ? ('上次同步 ' + p115FmtTime(ms.started_at) + '（已完成）· 新增 ' + (ms.written || 0) + '，未变 ' + (ms.unchanged || 0) + '，跳过 ' + (ms.skipped || 0) + (ms.scan_failed ? ('，扫描失败 ' + ms.scan_failed) : '') + durText)
            : '暂无同步记录';
        }
        row.append(head, note);
        box.append(row);
      }
      if (!(d.mappings || []).length) {
        const empty = document.createElement('div');
        empty.className = 'hint';
        empty.textContent = '尚未配置分享映射，可在下方添加 115 分享链接并保存。';
        box.append(empty);
      }
    }
    if (statusEl) {
      statusEl.textContent = '全部分享汇总 · 已点播缓存共 ' + Number(d.received_count || 0) + ' 个视频 · 最近同步：'
        + (P115_STATE_NAMES[r.state] || '尚未同步')
        + (r.state === 'completed' ? (' · 写入 ' + (r.written || 0) + '，未变化 ' + (r.unchanged || 0) + '，跳过 ' + (r.skipped || 0) + (r.scan_failed ? ('，扫描失败 ' + r.scan_failed) : '')) : '')
        + (r.error ? (' · ' + r.error) : '');
    }
    renderP115ShareLive(r);
  });
}

async function stopP115ShareSync() {
  const stopBtn = elById('p115ShareStopBtn');
  const fb = elById('p115ShareFeedback');
  if (stopBtn) stopBtn.disabled = true;
  if (fb) fb.textContent = '正在停止分享同步…';
  try {
    const r = await p115Api('/share/stop', { method: 'POST' });
    if (fb) fb.textContent = r.message || '已发送停止指令';
    toast(r.message || '已发送停止指令', r.ok ? 'warn' : 'info');
    await refreshP115ShareStatus();
  } catch (e) {
    if (fb) fb.textContent = '停止失败：' + e.message;
    toast('停止分享同步失败 · ' + e.message, 'err');
    if (stopBtn) stopBtn.disabled = false;
  }
}

async function runP115ShareAction(cleanup) {
  const fb = elById('p115ShareFeedback');
  const applyBtn = elById('p115ShareCleanupApplyBtn');
  if (cleanup && applyBtn) { applyBtn.hidden = true; p115ShareCleanupEligible = 0; }
  if (fb) fb.textContent = cleanup ? '正在核对临时接收目录…' : '正在启动后台分享同步…';
  try {
    if (cleanup) {
      const d = await p115Api('/share/cleanup', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ dry_run: true })
      });
      const eligible = Number(d.eligible || 0);
      const hours = Number(d.hours ?? (Number(d.days || 0) * 24));
      const skippedPlaying = Number(d.skipped_playing || 0);
      p115ShareCleanupEligible = hours ? eligible : 0;
      if (applyBtn) {
        applyBtn.hidden = !(hours && eligible > 0);
        if (eligible > 0) applyBtn.textContent = '清理 ' + eligible + ' 个到期缓存';
      }
      const ttlLabel = hours >= 24 && hours % 24 === 0 ? ((hours / 24) + ' 天（' + hours + ' 小时）') : (hours + ' 小时');
      const protectNote = skippedPlaying > 0 ? ('，已保护 ' + skippedPlaying + ' 个播放中/近期观看缓存') : '';
      if (fb) fb.textContent = hours
        ? ('保留 ' + ttlLabel + '，符合清理条件 ' + eligible + ' 个' + protectNote + '，未删除文件。' + (eligible > 0 ? '确认无误后可点击「清理到期缓存」执行。' : ''))
        : '临时文件自动清理已关闭（保留时长为 0）。';
      return;
    }
    const r = await p115Api('/share/sync', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ background: true })
    });
    if (r && (r.started || r.state === 'running')) {
      p115ShareWasRunning = true;
      startP115SharePoll();
      if (fb) fb.textContent = '已在后台启动全部分享串行同步（共 ' + Number(r.queue_total || 1) + ' 项），关闭页面也不会中断，下方实时显示进度。';
      toast('后台分享同步已启动', 'ok');
      await refreshP115ShareStatus();
      return;
    }
    const scanNote = Number(r.scan_triggered || 0) > 0
      ? ('，已触发媒体库扫描 ' + Number(r.scan_triggered) + ' 项')
      : '';
    const scanFail = Number(r.scan_failures || 0) > 0
      ? ('（扫库失败 ' + Number(r.scan_failures) + '）')
      : '';
    if (fb) fb.textContent = '同步完成：写入 ' + (r.written || 0) + '，未变 ' + (r.unchanged || 0) + '，跳过 ' + (r.skipped || 0) + scanNote + scanFail;
    await refreshP115ShareStatus();
  } catch (e) {
    if (fb) fb.textContent = '操作失败：' + e.message;
  }
}

async function runP115SingleShareSync(name, btn) {
  if (!name) return;
  const fb = elById('p115ShareFeedback');
  if (btn) btn.disabled = true;
  if (fb) fb.textContent = '正在后台启动分享「' + name + '」同步…';
  try {
    const r = await p115Api('/share/sync', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ dry_run: false, name, background: true })
    });
    if (r && (r.started || r.state === 'running')) {
      p115ShareWasRunning = true;
      startP115SharePoll();
      if (fb) fb.textContent = '已在后台启动分享「' + name + '」，关闭页面也不会中断，下方实时显示进度。';
      toast('分享「' + name + '」已转入后台同步', 'ok');
      await refreshP115ShareStatus();
      return;
    }
    const scanNote = Number(r.scan_triggered || 0) > 0 ? ('，已触发媒体库扫描 ' + Number(r.scan_triggered) + ' 项') : '';
    const scanFail = Number(r.scan_failures || 0) > 0 ? ('（扫库失败 ' + Number(r.scan_failures) + '）') : '';
    if (fb) fb.textContent = '分享「' + name + '」同步完成：写入 ' + (r.written || 0) + '，未变 ' + (r.unchanged || 0) + '，跳过 ' + (r.skipped || 0) + scanNote + scanFail;
    toast('分享「' + name + '」同步完成');
    await refreshP115ShareStatus();
  } catch (e) {
    if (fb) fb.textContent = '同步「' + name + '」失败：' + e.message;
    toast('单条分享同步失败 · ' + e.message);
    if (btn) btn.disabled = !p115LoggedIn;
  }
}

async function runP115ShareCleanupApply() {
  if (!p115ShareCleanupEligible) { toast('请先点击「预览清理临时接收」核对到期数量'); return; }
  if (!await uiConfirm('确认清理临时接收目录内 ' + p115ShareCleanupEligible + ' 个到期缓存文件？仅清理独立临时接收目录，绝不触碰自有媒体库。', { title: '清理到期缓存', danger: true })) return;
  const fb = elById('p115ShareFeedback');
  const applyBtn = elById('p115ShareCleanupApplyBtn');
  if (applyBtn) applyBtn.disabled = true;
  if (fb) fb.textContent = '正在清理到期临时接收缓存…';
  try {
    const d = await p115Api('/share/cleanup', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ dry_run: false })
    });
    p115ShareCleanupEligible = 0;
    if (applyBtn) applyBtn.hidden = true;
    const deleted = Number(d.deleted ?? d.cleaned ?? 0);
    const failed = Number(d.failed || 0);
    const skippedPlaying = Number(d.skipped_playing || 0);
    const protectNote = skippedPlaying > 0 ? ('，已跳过 ' + skippedPlaying + ' 个播放中/近期观看缓存') : '';
    if (fb) fb.textContent = '清理完成：已清理 ' + deleted + ' 个到期缓存' + protectNote + (failed ? ('，失败 ' + failed + ' 个') : '') + '。';
    toast('临时接收缓存清理完成');
    await refreshP115ShareStatus();
  } catch (e) {
    if (fb) fb.textContent = '清理失败：' + e.message;
    toast('清理失败 · ' + e.message);
  } finally {
    if (applyBtn) applyBtn.disabled = !p115LoggedIn;
  }
}

function refreshP115Account(forceRefresh=false) {
  return readP115Status('account','/login/info' + (forceRefresh ? '?refresh=true' : ''),d=>{
    p115LoggedIn = Boolean(d.logged_in && !d.error);
    applyP115Gates();
    updateP115HeaderAndKpi(d, null, null);
    const badge = elById('p115AccountBadge');
    if (badge) {
      if (!d.logged_in) {
        badge.hidden = !forceRefresh;
        badge.className = 'p115-badge-err';
        badge.textContent = '尚未登录 115：请扫码登录或粘贴 Cookie 后保存。';
      } else if (d.error) {
        badge.hidden = false;
        badge.className = 'p115-badge-err';
        badge.textContent = '凭据检测失败，请重新登录或重试';
      } else {
        badge.hidden = !forceRefresh;
        badge.className = 'p115-badge-ok';
        badge.textContent = d.space_total != null
          ? '检测通过 · 已用 '+p115FmtSpace(d.space_used)+' / '+p115FmtSpace(d.space_total)+'（剩余 '+p115FmtSpace(d.space_free)+'）'
          : '检测通过 · 凭据有效';
      }
    }
  },forceRefresh);
}

function checkP115Account() { refreshP115Account(true); }

function refreshP115Sync() {
  return readP115Status('sync','/strm/status',s=>{
    p115SyncRunning = s.state === 'running';
    applyP115Gates();
    updateP115HeaderAndKpi(null, s, null);
    const box = elById('p115SyncStatusBox');
    if (!box) return;
    box.replaceChildren();
    const addLine = (label, text, color) => {
      const div = document.createElement('div');
      if (color) div.style.color = color;
      if (label) {
        const b = document.createElement('b');
        b.textContent = label;
        div.append(b);
      }
      div.append(document.createTextNode(text));
      box.append(div);
    };
    addLine('状态：', (P115_STATE_NAMES[s.state] || s.state || '—')
      + (s.mode ? ('（' + (s.mode === 'full' ? '全量' : '增量') + '）') : '')
      + (s.mapping_count > 1 ? (' · ' + Number(s.mapping_count) + ' 个映射') : ''));
    if (s.state === 'running') {
      addLine('实时进度：', `已扫描 ${Number(s.seen || 0)} · 写入 ${Number(s.written || 0)} · 未变 ${Number(s.unchanged || 0)}` + (s.running_for ? (' · 已运行 ' + Number(s.running_for) + 's') : ''), 'var(--warn)');
    }
    if (s.state === 'running' && s.throttle_wait > 0) {
      addLine('', `⏸ 115 限速冷却中：${Number(s.throttle_wait)}s 后自动继续（${s.throttle_reason || ''}）`, 'var(--warn)');
    }
    addLine('上次同步：', `${p115FmtTime(s.synced_at)} · 写入 ${Number(s.written || 0)} · 未变化 ${Number(s.unchanged || 0)} · 附属 ${Number(s.sidecars || 0)} · 清理 ${Number(s.deleted || 0)}` + (s.skipped ? (' · 跳过 ' + Number(s.skipped)) : ''));
    addLine('下次计划：', `${p115FmtTime(s.next_run_at)} · Cron：${s.cron || '—'}`);
    addLine('断点记录：', s.checkpoint_dirs ? ('已记录 ' + Number(s.checkpoint_dirs) + ' 个目录（上次未跑完）') : '暂无断点');
    if (s.error) addLine('错误：', String(s.error), 'var(--err)');
    if (s.life_error) addLine('生活事件提示：', String(s.life_error), 'var(--warn)');
    if (s.scan_notice) addLine('', String(s.scan_notice), 'var(--warn)');
  });
}

async function startP115Sync(mode) {
  if (mode === 'full' && !await uiConfirm('全量同步会扫描整个 115 监控目录（大库耗时较长且易触发限速），日常新片建议用「增量同步」。确认开始全量同步？', { title: '全量同步确认', danger: true })) return;
  try {
    await p115Api('/strm/' + mode, { method: 'POST' });
    toast(mode === 'full' ? '全量同步已开始' : '增量同步已开始');
    setTimeout(refreshP115Sync, 800);
  } catch (e) { toast('启动同步失败 · ' + e.message); }
}

async function stopP115Sync() {
  try {
    const d = await p115Api('/strm/stop', { method: 'POST' });
    toast(d.message || (d.ok ? '已请求停止同步' : '当前无进行中的同步'));
    setTimeout(refreshP115Sync, 800);
  } catch (e) { toast('停止失败 · ' + e.message); }
}

async function clearP115Checkpoint() {
  if (!await uiConfirm('清除断点记录后，下次全量同步将从头扫描。确认清除？', { title: '清理断点', danger: true })) return;
  try {
    const d = await p115Api('/strm/clear-checkpoint', { method: 'POST' });
    toast('已清除 ' + Number(d.cleared || 0) + ' 个映射的断点');
    refreshP115Sync();
  } catch (e) { toast('清理断点失败 · ' + e.message); }
}

function exportP115Config() {
  const a = document.createElement('a');
  a.href = P115_BASE + '/config/export';
  a.click();
  toast('已触发 STRM 配置导出（不含 Cookie 与分享码）');
}

function importP115Config() {
  const input = document.createElement('input');
  input.type = 'file';
  input.accept = '.json,application/json';
  input.onchange = async () => {
    const f = input.files[0];
    if (!f) return;
    try {
      const parsed = JSON.parse(await f.text());
      const values = parsed && typeof parsed === 'object' ? (parsed.values || parsed) : null;
      if (!values || typeof values !== 'object' || Array.isArray(values)) throw new Error('备份格式不正确');
      await p115Api('/config/import', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ values }) });
      await loadP115Config();
      toast('STRM 配置已导入（Cookie 不受影响）');
      await loadP115Hub(false);
    } catch (e) { toast('导入失败 · ' + e.message); }
  };
  input.click();
}

let cronRev=0;
function previewP115Cron() {
  const token=++cronRev;
  clearTimeout(p115CronTimer);
  p115CronTimer = setTimeout(async () => {
    const expr = (elById('p115SyncCron')?.value || '').trim();
    const list = elById('p115CronRuns');
    const err = elById('p115CronError');
    if (err) err.textContent = '';
    try {
      const d = await p115Api('/sync/next-runs' + (expr ? ('?expr=' + encodeURIComponent(expr)) : ''));
      if (token!==cronRev) return;
      if (list) {
        list.replaceChildren();
        for (const r of (d.runs || [])) {
          const li = document.createElement('li');
          li.textContent = String(r);
          list.append(li);
        }
      }
    } catch (e) {
      if (token!==cronRev) return;
      if (list) list.replaceChildren();
      if (err) err.textContent = e.message;
    }
  }, 350);
}

let pathRev=0;
async function resolveP115CidPath() {
  const token=++pathRev;
  const cid = (elById('p115CloudCid')?.value || '').trim();
  const out = elById('p115CidPath');
  if (!out) return;
  if (!cid) { out.value = ''; return; }
  try {
    const d = await p115Api('/dirs?cid=' + encodeURIComponent(cid));
    if (token!==pathRev || cid!==elById('p115CloudCid').value.trim()) return;
    out.value = (d.path && d.path.length) ? ('/' + d.path.map((x) => x.name).join('/')) : '/（根目录）';
  } catch { if (token===pathRev) out.value = '（宿主正忙，暂未解析到该 CID，稍后刷新重试）'; }
}

const p115FieldIds = {
    share_receive_cid: 'p115ShareReceiveCid', share_cleanup_hours: 'p115ShareCleanupHours',
    share_sync_interval_hours: 'p115ShareIntervalHours', cookie: 'p115Cookie',
    api_user_agent: 'p115ApiUa', request_interval: 'p115ReqInterval',
    retry_cooldown: 'p115RetryCooldown', retry_max: 'p115RetryMax',
    strm_base_url: 'p115StrmBaseUrl', prefetch_episodes: 'p115Prefetch',
    link_cache_minutes: 'p115LinkCache', cloud_cid: 'p115CloudCid',
    strm_directory: 'p115StrmDir', video_suffixes: 'p115VideoSuffixes',
    min_video_mb: 'p115MinVideoMb',
    max_entries: 'p115MaxEntries', sync_cron: 'p115SyncCron', life_interval: 'p115LifeInterval'
  };
function readP115Field(f) {
  if (f === 'share_mappings') return JSON.stringify(p115ShareRows.filter((m) => m.share_code || m.name || m.strm_directory).map((m) => {
    const out = {
      name: m.name, share_code: m.share_code, receive_code: m.receive_code, share_cid: m.share_cid || '0', strm_directory: m.strm_directory
    };
    if (m.split_tv && m.tv_strm_directory) out.tv_strm_directory = m.tv_strm_directory;
    return out;
  }));
  if (f === 'mappings') return p115MapRows.length ? JSON.stringify(p115MapRows.map((m) => ({
    name: (m.name || '').trim(), cloud_cid: (m.cid || '').trim(), strm_directory: (m.dir || '').trim()
  }))) : '';
  if (f === 'video_suffixes') {
    const raw = (elById('p115VideoSuffixes')?.value || '').split(/[,，\s]+/).map((s) => s.trim().toLowerCase()).filter(Boolean);
    return raw.map((s) => (s.startsWith('.') ? s : ('.' + s))).join(',');
  }
  if (document.querySelector('.p115-chips[data-p115-chip="' + f + '"]')) {
    const v = getP115Chip(f);
    return P115_BOOL.has(f) ? (v === 'true') : v;
  }
  const el = elById(p115FieldIds[f]);
  if (!el) return undefined;
  const v = el.value.trim();
  if (P115_NUM.has(f)) return v === '' ? undefined : Number(v);
  return v;
}

async function saveP115Section(sec) {
  const values={};
  for (const f of P115_PAGES[sec]) {
    const v=readP115Field(f);
    if (v!==undefined && (f!=='cookie' || v)) values[f]=v;
  }
  if (Object.keys(values).length) await writeP115Section(sec,'/config',{values});
}
async function resetP115Section(sec) {
  const extra=sec==='account'?'，同时清除登录凭据并退出登录':'';
  if (await uiConfirm('仅重置「'+sectionNames[sec]+'」并丢弃该区未保存的修改'+extra+'，继续？', { title: '重置配置区', danger: true })) {
    await writeP115Section(sec,'/config/reset',{fields:P115_PAGES[sec]});
  }
}
async function writeP115Section(sec,path,body) {
  const d=p115Drafts[sec];
  if (!p115Config || d.busy) return;
  const ticket={edit:d.edit,rev:++d.rev};
  d.busy=true;
  applyP115Gates();
  let sent=false;
  let resp=null;
  try {
    resp = await p115Api(path,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    sent=true;
    await loadP115Config(sec,ticket);
    const suffix = path==='/config' ? (resp && resp.hot ? '已热生效' : '已保存') : '已重置';
    toast(sectionNames[sec]+suffix+(d.dirty?'，后续编辑仍未保存':''), 'ok');
    if (sec==='share') await refreshP115ShareStatus();
    else if (sec==='account') await refreshP115Account(false);
    else if (sec!=='strm') await refreshP115Sync();
  } catch(e) { toast(sent?'写入完成，重新读取失败，已保留表单':('写入失败：'+(e?.message||'请重试'))); }
  finally { d.busy=false; applyP115Gates(); }
}

function renderP115RewriteResult(d) {
  const badge = elById('p115RewriteResult');
  const prog = elById('p115RewriteProgress');
  const bar = elById('p115RewriteBar');
  const text = elById('p115RewriteProgressText');
  if (!d) return;
  if (d.state === 'running') {
    const total = Number(d.total || 0);
    const scanned = Number(d.scanned || 0);
    const pct = total > 0 ? Math.min(100, Math.round(scanned / total * 100)) : 0;
    if (prog) prog.hidden = false;
    if (bar) bar.style.width = pct + '%';
    if (text) {
      const eta = d.eta_seconds != null ? (' · 预计剩余 ' + Number(d.eta_seconds) + 's') : '';
      text.textContent = (d.dry_run ? '预览中 ' : '替换中 ') + scanned + (total ? (' / ' + total + ' (' + pct + '%)') : '')
        + ' · ' + (d.dry_run ? '可替换 ' : '已替换 ') + Number(d.rewritten || 0)
        + ' · 未变 ' + Number(d.unchanged || 0) + eta;
    }
    if (badge) badge.hidden = true;
    return;
  }
  if (prog) prog.hidden = true;
  if (d.state === 'idle') return;
  if (d.state === 'failed') {
    if (badge) {
      badge.className = 'p115-badge-err';
      badge.textContent = '替换失败：' + (d.error || '未知错误');
      badge.hidden = false;
    }
    return;
  }
  if (d.state === 'cancelled') {
    if (badge) {
      badge.className = 'p115-badge-warn';
      badge.textContent = '已取消：已扫描 ' + Number(d.scanned || 0) + ' · ' + (d.dry_run ? '可替换 ' : '已替换 ') + Number(d.rewritten || 0);
      badge.hidden = false;
    }
    return;
  }
  if (d.dry_run) {
    p115RewritePreview = { target: String(d.target || ''), edit: p115Drafts.strm.edit };
  }
  const parts = [
    '目标：' + d.target, '扫描 ' + Number(d.scanned || 0),
    (d.dry_run ? '可替换 ' : '已替换 ') + Number(d.rewritten || 0), '已是最新 ' + Number(d.unchanged || 0)
  ];
  if (d.modified) parts.push('手工修改跳过 ' + d.modified);
  if (d.failed) parts.push('读取失败 ' + d.failed);
  if (badge) {
    badge.className = (d.rewritten || d.unchanged) ? 'p115-badge-ok' : 'p115-badge-warn';
    badge.textContent = parts.join(' · ');
    badge.hidden = false;
  }
}

async function pollP115RewriteStatus(silent=false) {
  clearTimeout(p115RewriteTimer);
  try {
    const d = await p115Api('/strm/rewrite/status');
    const wasBusy = p115RewriteBusy;
    p115RewriteBusy = d.state === 'running';
    applyP115Gates();
    renderP115RewriteResult(d);
    if (d.state === 'running') {
      p115RewriteTimer = setTimeout(() => pollP115RewriteStatus(false), 800);
    } else if (!silent && wasBusy) {
      if (d.state === 'completed') toast(d.dry_run ? '预览完成，未修改文件' : '存量地址替换完成');
      else if (d.state === 'cancelled') toast('存量地址替换已取消');
      else if (d.state === 'failed') toast('替换失败 · ' + (d.error || '请重试'));
    }
  } catch (e) {
    if (!silent) {
      p115RewriteBusy = false;
      applyP115Gates();
      toast('查询替换进度失败 · ' + e.message);
    }
  }
}

async function cancelP115Rewrite() {
  const btn = elById('p115RewriteCancelBtn');
  if (btn) btn.disabled = true;
  try {
    await p115Api('/strm/rewrite/cancel', { method: 'POST' });
    await pollP115RewriteStatus(false);
  } catch (e) {
    toast('取消失败 · ' + e.message);
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function rewriteP115Strm(preview) {
  if (p115RewriteBusy) return;
  if (p115Drafts.strm?.dirty) {
    toast('播放配置有未保存修改，请先点击「保存播放配置」后再预览或替换');
    return;
  }
  if (!preview && (!p115RewritePreview || p115RewritePreview.edit !== p115Drafts.strm.edit)) {
    toast('请先点击「预览存量地址替换」核对目标地址与数量');
    return;
  }
  if (!preview && !await uiConfirm('确认把存量 STRM 内的播放地址替换为「' + p115RewritePreview.target + '」？仅修改本插件生成的未手工改动文件。', { title: '执行存量 STRM 地址替换', danger: true })) return;
  p115RewriteBusy = true;
  applyP115Gates();
  renderP115RewriteResult({ state: 'running', dry_run: preview, scanned: 0, total: 0, rewritten: 0, unchanged: 0 });
  try {
    const body = preview
      ? { dry_run: true }
      : { dry_run: false, expected_target: p115RewritePreview.target };
    const d = await p115Api('/strm/rewrite/start', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
    if (d && d.state === 'running') {
      await pollP115RewriteStatus(false);
    } else {
      p115RewriteBusy = false;
      applyP115Gates();
      renderP115RewriteResult({ state: 'completed', ...d });
      toast(preview ? '预览完成，未修改文件' : '存量地址替换完成');
    }
  } catch (e) {
    p115RewriteBusy = false;
    applyP115Gates();
    renderP115RewriteResult({ state: 'failed', error: e.message });
    toast('替换失败 · ' + e.message);
  }
}

async function diagP115Net() {
  toast('正在诊断到 115 扫码接口的网络连通性…');
  try {
    const d = await p115Api('/login/diag');
    if (d.ok) toast(`115 网络正常（耗时 ${d.elapsed}s）`);
    else toast('115 网络诊断异常：' + Object.entries(d.checks || {}).map(([k, v]) => `${k}:${v.detail}`).join('；'));
  } catch (e) { toast('网络诊断失败 · ' + e.message); }
}

async function startP115QrLogin() {
  if (p115LoggedIn && !await uiConfirm('检测到已登录，重新扫码会在 115 端替换同类型设备登录，确定继续？', { title: '重新扫码登录' })) return;
  p115QrRefresh = 0;
  const dev = elById('p115Device')?.value || 'wechatmini';
  showP115Modal('p115QrModal');
  await fetchP115Qr(dev, false);
}

async function fetchP115Qr(device, auto) {
  const token=++qrRev;
  p115QrDevice = device;
  const img = elById('p115QrImg');
  const st = elById('p115QrState');
  if (img) img.style.visibility = 'hidden';
  if (st) st.textContent = auto ? '二维码已过期，正在自动刷新…' : '正在获取 115 登录二维码…';
  try {
    await p115Api('/login/start', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ device }) });
  } catch (e) {
    if (st) st.textContent = '获取二维码失败：' + e.message;
    return;
  }
  if (token!==qrRev) return;
  if (img) {
    img.onload = () => { img.style.visibility = 'visible'; };
    img.onerror = () => {
      img.style.visibility = 'hidden';
      if (token===qrRev && st) st.textContent = '二维码图片加载失败，请点击「刷新二维码」重试';
    };
    img.src = P115_BASE + '/login/qr?t=' + Date.now();
  }
  if (st) st.textContent = '请用手机 115 App 扫码确认';
  pollP115Qr();
}

function regenP115Qr() { fetchP115Qr(p115QrDevice || elById('p115Device')?.value || 'wechatmini', false); }
let activeP115Modal,returnFocus,qrRev=0;
function showP115Modal(id) {
  returnFocus=document.activeElement;
  activeP115Modal=elById(id);
  activeP115Modal.setAttribute('aria-label',activeP115Modal.querySelector('h3').textContent);
  activeP115Modal.hidden=false;
  document.querySelector('.page').inert=true;
  activeP115Modal.querySelector('button').focus();
}
function closeP115Modal() {
  if (!activeP115Modal) return;
  if (activeP115Modal.id==='p115CidModal') pickerRev++;
  if (activeP115Modal.id==='p115QrModal') { qrRev++; clearTimeout(p115LoginTimer); }
  activeP115Modal.hidden=true;
  activeP115Modal=null;
  document.querySelector('.page').inert=false;
  returnFocus?.focus();
}
function closeP115Qr() { closeP115Modal(); }

async function pollP115Qr() {
  const token=qrRev;
  clearTimeout(p115LoginTimer);
  try {
    const d = await p115Api('/login/poll', { method: 'POST' });
    if (token!==qrRev) return;
    const st = elById('p115QrState');
    const labels = { waiting: '等待扫码…', scanned: '已扫码，请在手机确认', logged_in: '✔ 登录成功，凭据已加密保存', expired: '二维码已过期，正在刷新…', cancelled: '已取消登录' };
    if (st) st.textContent = labels[d.state] || d.state;
    if (d.state === 'logged_in') {
      p115LoggedIn = true;
      refreshP115Account(true);
      p115LoginTimer=setTimeout(() => { closeP115Qr(); }, 1000);
    } else if (d.state === 'expired') {
      p115QrRefresh++;
      if (p115QrRefresh <= 5) await fetchP115Qr(p115QrDevice, true);
    } else if (d.state === 'waiting' || d.state === 'scanned') {
      p115LoginTimer = setTimeout(pollP115Qr, 2500);
    }
  } catch { if (token===qrRev) p115LoginTimer = setTimeout(pollP115Qr, 5000); }
}

async function openP115PickerFor(inputEl) {
  p115PickerCallback = null;
  p115PickerInput = inputEl;
  const titleEl = elById('p115CidModalTitle');
  if (titleEl) titleEl.textContent = '选择 115 网盘目录';
  showP115Modal('p115CidModal');
  await loadP115PickerDirs((inputEl && inputEl.value.trim()) || '0');
}

async function openP115PickerWithCallback(title, startCid, onPick) {
  p115PickerInput = null;
  p115PickerCallback = onPick;
  const titleEl = elById('p115CidModalTitle');
  if (titleEl) titleEl.textContent = title || '选择 115 网盘目录';
  showP115Modal('p115CidModal');
  await loadP115PickerDirs(startCid || '0');
}

let pickerRev=0;
async function loadP115PickerDirs(cid) {
  const token=++pickerRev;
  const choose=elById('p115CidModal').querySelector('.primary');
  choose.disabled=true;
  const list = elById('p115PickerList');
  const crumbs = elById('p115PickerCrumbs');
  if (list) list.textContent = '正在加载目录…';
  try {
    const d = await p115Api('/dirs?cid=' + encodeURIComponent(cid));
    if (token!==pickerRev) return;
    choose.disabled=false;
    p115PickerCid = d.cid;
    p115PickerPath = d.path || [];
    if (crumbs) {
      crumbs.replaceChildren();
      const rootA = document.createElement('button');
      rootA.textContent = '根目录';
      rootA.onclick = () => loadP115PickerDirs('0');
      crumbs.append(rootA);
      for (const seg of p115PickerPath) {
        crumbs.append(document.createTextNode(' / '));
        const a = document.createElement('button');
        a.textContent = seg.name;
        a.onclick = () => loadP115PickerDirs(seg.cid);
        crumbs.append(a);
      }
    }
    if (list) {
      list.replaceChildren();
      if (!(d.items || []).length) {
        const empty = document.createElement('div');
        empty.textContent = '（没有子目录）';
        list.append(empty);
      }
      for (const item of (d.items || [])) {
        const row = document.createElement('button');
        row.textContent = '📁 ' + item.name;
        row.onclick = () => loadP115PickerDirs(item.id);
        list.append(row);
      }
    }
  } catch (e) {
    if (token===pickerRev && list) list.textContent = '加载失败：' + e.message;
  }
}

function pickP115CurrentDir() {
  if (p115PickerCallback) {
    const cb = p115PickerCallback;
    const cid = p115PickerCid;
    const label = p115PickerPath.length ? ('/' + p115PickerPath.map((x) => x.name).join('/')) : '/（根目录）';
    p115PickerCallback = null;
    closeP115Modal();
    cb(cid, label);
    return;
  }
  if (p115PickerInput) {
    p115PickerInput.value = p115PickerCid;
    p115PickerInput.dispatchEvent(new Event('input', { bubbles: true }));
    if (p115PickerInput === elById('p115CloudCid')) {
      pathRev++;
      const out = elById('p115CidPath');
      if (out) out.value = p115PickerPath.length ? ('/' + p115PickerPath.map((x) => x.name).join('/')) : '/（根目录）';
    }
  }
  closeP115Modal();
}

let browseRev=0;
async function browseP115Files() {
  const token=++browseRev;
  const cid = (elById('p115BrowseCid')?.value || '0').trim() || '0';
  const tbody = elById('p115FilesBody');
  if (tbody) {
    tbody.replaceChildren();
    const tr = document.createElement('tr');
    const td = document.createElement('td');
    td.colSpan = 3; td.className = 'hint'; td.textContent = '正在读取目录…';
    tr.append(td); tbody.append(tr);
  }
  try {
    const d = await p115Api('/browse?cid=' + encodeURIComponent(cid) + '&offset=' + p115Offset);
    if (token!==browseRev) return;
    if (Number(d.limit) > 0) p115PageSize = Number(d.limit);
    const items = Array.isArray(d.items) ? d.items : [];
    p115HasNextPage = d.count != null
      ? (p115Offset + items.length < Number(d.count))
      : (items.length >= p115PageSize);
    applyP115Gates();
    if (!tbody) return;
    tbody.replaceChildren();
    if (!items.length) {
      const tr = document.createElement('tr');
      const td = document.createElement('td');
      td.colSpan = 3; td.textContent = '（目录为空）';
      tr.append(td); tbody.append(tr); return;
    }
    for (const f of items) {
      const tr = document.createElement('tr');
      const tdName = document.createElement('td');
      tdName.textContent = (f.is_dir ? '📁 ' : '🎞 ') + f.name;
      const tdSize = document.createElement('td');
      tdSize.textContent = f.is_dir ? '—' : p115FmtSpace(f.size);
      const tdOps = document.createElement('td');
      tdOps.className = 'actions';
      if (f.is_dir) {
        const b = document.createElement('button');
        b.type = 'button'; b.className = 'btn ghost'; b.textContent = '打开';
        b.onclick = () => { elById('p115BrowseCid').value = f.id; p115Offset = 0; browseP115Files(); };
        tdOps.append(b);
      } else if (f.pickcode) {
        const a = document.createElement('a');
        a.className = 'btn ghost'; a.textContent = '下载';
        a.href = P115_BASE + '/download/' + encodeURIComponent(f.pickcode);
        const diag = document.createElement('button');
        diag.type = 'button'; diag.className = 'btn ghost'; diag.textContent = '302 诊断';
        diag.onclick = () => runP115PlayTest(f.pickcode, f.name);
        tdOps.append(a, diag);
      }
      if (f.id) {
        const rn = document.createElement('button');
        rn.type = 'button'; rn.className = 'btn ghost p115-mut'; rn.textContent = '改名'; rn.hidden = !p115AllowChanges;
        rn.onclick = () => mutateP115Item('rename', f);
        const mv = document.createElement('button');
        mv.type = 'button'; mv.className = 'btn ghost p115-mut'; mv.textContent = '移动'; mv.hidden = !p115AllowChanges;
        mv.onclick = () => mutateP115Item('move', f);
        const cp = document.createElement('button');
        cp.type = 'button'; cp.className = 'btn ghost p115-mut'; cp.textContent = '复制'; cp.hidden = !p115AllowChanges;
        cp.onclick = () => mutateP115Item('copy', f);
        const trBtn = document.createElement('button');
        trBtn.type = 'button'; trBtn.className = 'btn danger p115-mut'; trBtn.textContent = '回收站'; trBtn.hidden = !p115AllowChanges;
        trBtn.onclick = () => mutateP115Item('trash', f);
        tdOps.append(rn, mv, cp, trBtn);
      }
      tr.append(tdName, tdSize, tdOps);
      tbody.append(tr);
    }
  } catch (e) {
    if (token!==browseRev) return;
    if (tbody) {
      tbody.replaceChildren();
      const tr = document.createElement('tr');
      const td = document.createElement('td');
      td.colSpan = 3; td.textContent = '读取失败：' + e.message;
      tr.append(td); tbody.append(tr);
    }
  }
}

async function newP115Folder() {
  const name = await uiPrompt('请输入新目录名称：', '', { title: '新建 115 目录', placeholder: '例如 新建文件夹' });
  if (!name || !name.trim()) return;
  const parent_id = (elById('p115BrowseCid')?.value || '0').trim() || '0';
  try {
    await p115Api('/files', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ action: 'mkdir', parent_id, name: name.trim(), confirmed: true }) });
    toast('目录已创建');
    await browseP115Files();
  } catch (e) { toast('新建目录失败 · ' + e.message); }
}

async function mutateP115Item(action, item) {
  if (!p115AllowChanges) { toast('请先在「账号与播放」开启「允许修改 115 网盘文件」'); return; }
  const labels = { rename: '改名', move: '移动', copy: '复制', trash: '移入回收站' };
  const execMutate = async (payload) => {
    try {
      await p115Api('/files', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      toast(labels[action] + '成功');
      await browseP115Files();
    } catch (e) {
      toast(labels[action] + '失败 · ' + e.message);
    }
  };
  const payload = { action, file_id: String(item.id || ''), confirmed: true };
  if (action === 'rename') {
    const nextName = await uiPrompt('输入新名称：', item.name || '', { title: '重命名 115 文件' });
    if (!nextName || nextName.trim() === item.name) return;
    payload.name = nextName.trim();
    await execMutate(payload);
  } else if (action === 'move' || action === 'copy') {
    const startCid = (elById('p115BrowseCid')?.value || '0').trim() || '0';
    await openP115PickerWithCallback(`选择目标目录（${labels[action]}「${item.name || ''}」）`, startCid, async (targetCid) => {
      if (!targetCid) return;
      await execMutate({ ...payload, parent_id: String(targetCid) });
    });
  } else if (action === 'trash') {
    if (!await uiConfirm(`确认将「${item.name}」移入 115 回收站？`, { title: '移入回收站', danger: true })) return;
    await execMutate(payload);
  }
}

async function runP115PlayTest(pickcode, name) {
  const modal = elById('p115DiagModal');
  const box = elById('p115DiagReport');
  if (box) box.textContent = '正在检测：直链签发 → CDN Range 0-1023 拉流探测…';
  if (modal) showP115Modal(modal.id);
  try {
    const r = await p115Api('/play/test', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ pickcode }) });
    const lines = ['文件：' + (name || pickcode), '提取码：' + pickcode, '', '—— 直链签发 ——'];
    for (const s of (r.sign || [])) lines.push(s.ok ? (`✓ ${s.label}  f=${s.f}  host=${s.host}`) : (`✗ ${s.label}  ${s.error || ''}`));
    lines.push('', '—— CDN 拉流探测（Range 0-1023）——');
    if ((r.cdn || []).length) {
      for (const c of r.cdn) lines.push((c.ok ? '✓ HTTP ' : '✗ HTTP ') + c.status + '  ' + c.label);
    } else lines.push('（签发失败，跳过拉流探测）');
    if (box) box.textContent = lines.join('\n');
  } catch (e) {
    if (box) box.textContent = '诊断请求失败：' + e.message;
  }
}

function refreshP115Logs() {
  return readP115Status('logs','/log/list',d=>{
    const ol1 = elById('p115RuntimeLog');
    if (ol1) {
      ol1.replaceChildren();
      if (!(d.events || []).length) { const li = document.createElement('li'); li.textContent = '暂无事件'; ol1.append(li); }
      for (const e of (d.events || [])) {
        const li = document.createElement('li');
        li.textContent = `${e.time} [${e.source}] ${e.message}`;
        if (e.level === 'error') li.style.color = 'var(--err)';
        else if (e.level === 'warn') li.style.color = 'var(--warn)';
        ol1.append(li);
      }
    }
    const ol2 = elById('p115SyncHistory');
    if (ol2) {
      ol2.replaceChildren();
      if (!(d.history || []).length) { const li = document.createElement('li'); li.textContent = '尚未有运行记录'; ol2.append(li); }
      for (const h of (d.history || [])) {
        const li = document.createElement('li');
        const head = document.createElement('div');
        head.textContent = `${h.time} ${h.mode === 'full' ? '全量' : '增量'} · 耗时 ${h.elapsed != null ? h.elapsed + 's' : '—'} · 扫描 ${h.seen || 0} · 写入 ${h.written || 0} · 未变 ${h.unchanged || 0} · 附属 ${h.sidecars || 0} · 清理 ${h.deleted || 0}`;
        li.append(head);
        for (const m of (h.mappings || [])) {
          const sub = document.createElement('div');
          sub.textContent = `  ↳ ${m.name}：扫描 ${m.seen || 0} · 写入 ${m.written || 0} · 未变 ${m.unchanged || 0}`;
          li.append(sub);
        }
        if (h.error) {
          const err = document.createElement('div');
          err.style.color = 'var(--err)';
          err.textContent = '失败：' + h.error;
          li.append(err);
        }
        ol2.append(li);
      }
    }
  });
}

// Runtime refreshes never enter this path. Each section owns its read/write ticket.
async function loadP115Config(only,ticket) {
  const keys=only?[only]:Object.keys(P115_PAGES).filter(k=>!p115Drafts[k].dirty && !p115Drafts[k].busy);
  const tickets=keys.map(k=>ticket || {edit:p115Drafts[k].edit,rev:++p115Drafts[k].rev});
  const data=await p115Api('/config');
  if (!data?.values) throw Error('配置不可用');
  if (!p115Config) p115Config={values:{}};
  keys.forEach((key,i)=>{
    const d=p115Drafts[key];
    if (d.rev!==tickets[i].rev || d.edit!==tickets[i].edit) return;
    if (key==='account') Object.assign(p115Config,{devices:data.devices,device:data.device,secrets_set:data.secrets_set});
    if (key==='strm') p115Config.sample_play_url=data.sample_play_url;
    for (const f of P115_PAGES[key]) {
      let value=data.values[f] ?? data.defaults?.[f];
      if (f==='share_cleanup_hours' && (!value || Number(value)===0) && Number(data.values.share_cleanup_days || 0) > 0) {
        value = Number(data.values.share_cleanup_days) * 24;
      }
      p115Config.values[f]=value;
      if (p115FieldIds[f]) elById(p115FieldIds[f]).value=f==='cookie'?'':value ?? '';
      else setP115Chip(f,value);
    }
    renderP115Section(key,data.values);
    d.dirty=false;
    syncP115DirtyBar(key, false);
  });
  updateP115HeaderAndKpi(null,null,null);
  applyP115Gates();
}
function renderP115Section(key,v) {
  if (key==='strm') { p115RewritePreview=null; renderP115Example(); }
  if (key==='incr') previewP115Cron();
  if (key==='share') {
    try {
      const parsed = JSON.parse(v.share_mappings || '[]');
      p115ShareRows = Array.isArray(parsed) ? parsed.map(normalizeP115ShareRow) : [];
    } catch { p115ShareRows = []; }
    if (!p115ShareRows.length) addP115ShareRow(null,true);
    else renderP115Shares();
  }
  if (key==='full') {
    pathRev++;
    elById('p115CidPath').value='';
    try {
      const rawMaps = JSON.parse(v.mappings || '[]');
      p115MapRows = Array.isArray(rawMaps) ? rawMaps.map((m) => ({ name: m.name || '', cid: m.cloud_cid || '', dir: m.strm_directory || '' })) : [];
    } catch { p115MapRows = []; }
    renderP115Mappings();
    const singleSel = elById('p115OwnLibSelect');
    if (singleSel) {
      const opts = p115LibraryRootOptions(false);
      populateP115LibSelect(singleSel, opts, p115MatchLibraryRoot(v.strm_directory || '', opts), '从现有影视库选择（自动生成目录）');
    }
  }
  if (key==='account') {
    p115AllowChanges = Boolean(p115Config?.values?.allow_cloud_changes);
    const ck = elById('p115Cookie');
    if (ck) ck.placeholder = (p115Config.secrets_set || []).includes('cookie') ? '已设置（扫码或粘贴），留空保持不变' : '尚未设置，请扫码登录或粘贴 Cookie';
    const sel = elById('p115Device');
    if (sel && p115Config.devices) {
      sel.replaceChildren();
      for (const [id, name] of Object.entries(p115Config.devices)) {
        const opt = document.createElement('option');
        opt.value = id; opt.textContent = `${name} (${id})`;
        sel.append(opt);
      }
      sel.value = p115Config.device || 'wechatmini';
    }
  }
}

let hubPending;
function loadP115Hub(manual=false) {
  if (hubPending) return manual ? hubPending.then(()=>loadP115Hub(true)) : hubPending;
  hubPending=readP115Hub(manual).finally(()=>{
    hubPending=null;
    elById('p115RefreshAll').disabled=false;
  });
  return hubPending;
}
async function readP115Hub(manual) {
  const pill=elById('p115EnginePill'),off=elById('p115OfflineBanner');
  elById('p115RefreshAll').disabled=true;
  try {
    const st=await p115Api('/status');
    if (!st || st.ok===false) throw Error('引擎未就绪');
    p115AllowChanges=Boolean(st.allow_cloud_changes);
    p115PlayStats = st.play_stats || null;
    if (!p115Config) await loadP115Config();
    updateP115HeaderAndKpi(null, null, null);
    applyP115Gates();
    pill.textContent='内置引擎在线';
    off.hidden=true;
  } catch {
    if (p115Config) {
      pill.textContent='宿主正忙';
      off.textContent='宿主当前正忙（可能正在扫库或上传），状态读取短暂超时，请稍后点击「刷新全部状态」重试。';
    } else {
      pill.textContent='模块未就绪';
      off.textContent='引擎或配置读取失败，请点击「刷新全部状态」重试。';
    }
    off.hidden=false;
    if (manual) toast('刷新失败 · 宿主正忙或配置暂不可用');
    return false;
  }
  if (currentView==='strm' && p115ActiveTab==='sync') resolveP115CidPath();
  const jobs={account:()=>refreshP115Account(false),sync:refreshP115Sync,share:refreshP115ShareStatus};
  if (manual || p115ActiveTab==='logs') jobs.logs=refreshP115Logs;
  const keys=Object.keys(jobs);
  const results=await Promise.all(keys.map(key=>{
    const r=readings[key];
    return !manual && !r.failed && Date.now()-r.at<5000 ? true : jobs[key]();
  }));
  const failed=keys.filter((k,i)=>!results[i]).map(k=>statusNames[k]);
  if (manual) toast(failed.length?(failed.length===keys.length?'全部刷新失败':'部分刷新失败')+' · '+failed.join('、'):'115 STRM 状态已刷新');
  return !failed.length;
}
function initCmsHeaderCapsules() {
  if (!readings.account.at) refreshP115Account(false);
  if (!readings.share.at) refreshP115ShareStatus();
  refreshTidyStatus().catch(()=>{
    elById('startTidy').textContent=elById('cmsTidyLight').textContent='云端整理 · 读取失败';
  });
}

window.addEventListener('pagehide',resetImport);
initP115Chips();
applyP115Gates();
elById('viewStrm').addEventListener('input',e=>{
  const section=e.target.closest('[data-config]');
  if (section) markP115Dirty(section.dataset.config);
  if (e.target.id==='p115CloudCid') { pathRev++; elById('p115CidPath').value=''; }
});
document.querySelector('.p115-subtabs').addEventListener('keydown',e=>{
  const tabs=[...e.currentTarget.querySelectorAll('[role=tab]')];
  const i=tabs.indexOf(e.target);
  const target={ArrowLeft:(i+tabs.length-1)%tabs.length,ArrowRight:(i+1)%tabs.length,Home:0,End:tabs.length-1}[e.key];
  if (target===undefined) return;
  e.preventDefault(); tabs[target].click(); tabs[target].focus({preventScroll:true});
});
document.addEventListener('keydown',e=>{
  if (activeP115Modal) {
    if (e.key==='Escape') { e.preventDefault(); closeP115Modal(); }
    if (e.key==='Tab') {
      const buttons=activeP115Modal.querySelectorAll('button:not(:disabled)');
      const first=buttons[0],last=buttons[buttons.length-1];
      if (document.activeElement===(e.shiftKey?first:last)) { e.preventDefault(); (e.shiftKey?last:first).focus(); }
    }
  } else if (e.key==='Escape') {
    if (!elById('statusPanel').hidden) { toggleHealth(false); elById('statusToggle').focus(); }
    if (elById('mobileMoreMenu') && !elById('mobileMoreMenu').hidden) toggleMobileMore(false);
    document.querySelectorAll('.sync-more[open]').forEach(d=>{ d.open=false; });
  }
});
document.addEventListener('click',e=>{
  if (!e.target.closest('#statusPanel,.health,#pageAction') && !elById('statusPanel').hidden) toggleHealth(false);
  if (!e.target.closest('#mobileMoreMenu,#navMore') && elById('mobileMoreMenu') && !elById('mobileMoreMenu').hidden) toggleMobileMore(false);
  if (!e.target.closest('.sync-more')) document.querySelectorAll('.sync-more[open]').forEach(d=>{ d.open=false; });
});
const observeAction=new MutationObserver(syncPageAction);
observeAction.observe(elById('dockSubmitBtn'),{childList:true,attributes:true});
observeAction.observe(elById('healthButton'),{attributes:true});
const observeIssues=new MutationObserver(renderAttention);
for (const id of ['cmsP115Light','cd2Light','healthSummary','sourceBadges','companionChips','re0Meter','inboxPanel']) {
  observeIssues.observe(elById(id),{childList:true,attributes:true,subtree:true});
}

refresh().then(() => { loadCompanionPlugins(false); initCmsHeaderCapsules(); }).catch(e=>{
  elById('wallRoot').textContent='订阅读取失败，请刷新重试';
  toast(e.message);
});
function pollP115() {
  if (document.hidden || hubPending) return;
  if (currentView==='strm' || p115SyncRunning) {
    refreshP115Sync();
    if (currentView==='strm' && p115ActiveTab==='logs') refreshP115Logs();
  }
}
setInterval(pollP115,5000);
document.addEventListener('visibilitychange',pollP115);
if (!(location.hash==='#share' || location.hash==='#strm')) setStrmTab('share',false);
if (location.hash === '#share') openStrmView('share');
else if (location.hash === '#strm') openStrmView('sync');
else if (location.hash === '#tidy') showView('tidy');
else if (location.hash === '#cfg') showView('cfg');
else if (location.hash === '#sources') showView('sources');
