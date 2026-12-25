const BASE = "/api/v1/plugins/yunpan-sub";
let state = {
  subscriptions: [],
  libraries: [],
  pending_inbox: [],
  tg_channels: [],
  tg_channel_aliases: {},
  tg_channel_meta: {},
  default_best_version: false,
  filter_specials: true,
  poll_interval_minutes: 30,
};
let addMode = "search";
let picked = null;
let activeSubId = null;
let tmdbList = [];
const inboxSelections = Object.create(null);

function toast(msg, kind) {
  const el = document.getElementById("toast");
  const text = String(msg || "");
  const resolved = kind || (
    /(失败|异常|错误|不可用|无法|拒绝|未就绪|超时)/.test(text) ? "err" :
    /(请先|未保存|已取消|暂不可|警告|限速|为空)/.test(text) ? "warn" :
    /(成功|已保存|已完成|已刷新|已复制|已创建|已清理|已重置|已删除|已热生效|已填入|已开始|已请求|已清除|已解除)/.test(text) ? "ok" : "info"
  );
  el.textContent = text;
  if (el.dataset) el.dataset.kind = resolved;
  el.style.display = "block";
  clearTimeout(window._tt);
  window._tt = setTimeout(() => { el.style.display = "none"; }, resolved === "err" ? 5000 : 3600);
}

let _uiDialogResolve = null;
function uiConfirm(message, opts = {}) {
  const dlg = document.getElementById("mcConfirmModal");
  if (!dlg || typeof dlg.showModal !== "function") {
    return Promise.resolve(typeof confirm === "function" ? Boolean(confirm(message)) : true);
  }
  return new Promise((resolve) => {
    if (_uiDialogResolve) { const prev = _uiDialogResolve; _uiDialogResolve = null; prev(false); }
    const titleEl = document.getElementById("mcDialogTitle");
    const msgEl = document.getElementById("mcDialogMsg");
    const inputEl = document.getElementById("mcDialogInput");
    const okBtn = document.getElementById("mcDialogOk");
    const cancelBtn = document.getElementById("mcDialogCancel");
    titleEl.textContent = opts.title || "操作确认";
    msgEl.textContent = String(message || "");
    inputEl.hidden = true;
    inputEl.value = "";
    okBtn.textContent = opts.okText || "确认";
    okBtn.className = opts.danger ? "btn danger" : "btn primary";
    cancelBtn.textContent = opts.cancelText || "取消";
    const finish = (val) => {
      if (!_uiDialogResolve) return;
      _uiDialogResolve = null;
      okBtn.onclick = null;
      cancelBtn.onclick = null;
      dlg.oncancel = null;
      if (dlg.open) dlg.close();
      resolve(val);
    };
    _uiDialogResolve = finish;
    okBtn.onclick = () => finish(true);
    cancelBtn.onclick = () => finish(false);
    dlg.oncancel = (e) => { e.preventDefault(); finish(false); };
    if (!dlg.open) dlg.showModal();
    okBtn.focus();
  });
}

function uiPrompt(message, defaultVal = "", opts = {}) {
  const dlg = document.getElementById("mcConfirmModal");
  if (!dlg || typeof dlg.showModal !== "function") {
    return Promise.resolve(typeof prompt === "function" ? prompt(message, defaultVal) : null);
  }
  return new Promise((resolve) => {
    if (_uiDialogResolve) { const prev = _uiDialogResolve; _uiDialogResolve = null; prev(null); }
    const titleEl = document.getElementById("mcDialogTitle");
    const msgEl = document.getElementById("mcDialogMsg");
    const inputEl = document.getElementById("mcDialogInput");
    const okBtn = document.getElementById("mcDialogOk");
    const cancelBtn = document.getElementById("mcDialogCancel");
    titleEl.textContent = opts.title || "请输入";
    msgEl.textContent = String(message || "");
    inputEl.hidden = false;
    inputEl.value = String(defaultVal ?? "");
    inputEl.placeholder = opts.placeholder || "";
    okBtn.textContent = opts.okText || "确定";
    okBtn.className = "btn primary";
    cancelBtn.textContent = opts.cancelText || "取消";
    const finish = (val) => {
      if (!_uiDialogResolve) return;
      _uiDialogResolve = null;
      okBtn.onclick = null;
      cancelBtn.onclick = null;
      inputEl.onkeydown = null;
      dlg.oncancel = null;
      if (dlg.open) dlg.close();
      resolve(val);
    };
    _uiDialogResolve = finish;
    okBtn.onclick = () => finish(inputEl.value);
    cancelBtn.onclick = () => finish(null);
    inputEl.onkeydown = (e) => { if (e.key === "Enter") { e.preventDefault(); finish(inputEl.value); } };
    dlg.oncancel = (e) => { e.preventDefault(); finish(null); };
    if (!dlg.open) dlg.showModal();
    inputEl.focus();
    inputEl.select();
  });
}

async function api(path, opts = {}) {
  const res = await fetch(BASE + path, {
    method: opts.method || (opts.body ? "POST" : "GET"),
    headers: opts.body ? { "Content-Type": "application/json" } : {},
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(data.detail || `HTTP ${res.status}`);
    err.status = res.status;
    throw err;
  }
  return data;
}

const tidyLabels = {
  archive:['归档','badge-ok'], duplicate_sha1:['SHA1重复','badge-anime'],
  duplicate_library:['库内重复','badge-warn'], redundant:['冗余','badge-err'], skip:['跳过','']
};
function tidyBadge(action, count='') {
  const [label, style] = tidyLabels[action];
  return '<span class="badge '+style+'">'+label+' '+escHtml(count)+'</span>';
}
let lastTidyItems = [];
let tidyManualTarget = null;
let tidyManualHits = [];
let tidyManualPicked = null;

function tidyItem(item, idx = -1) {
  const library = item.library_name || (item.library_id ? '媒体库 '+item.library_id : '');
  const label = [item.title, item.episode==='MOVIE'?'电影':item.episode,
    item.tmdb_id?'TMDB '+item.tmdb_id:'', item.subtitles?'字幕 '+item.subtitles:''].filter(Boolean).join(' · ');
  const archive = item.action==='archive';
  const dest = [archive ? library : '', item.target_name].filter(Boolean).join(' / ');
  const canManual = (item.action === 'redundant' || item.action === 'skip') && item.source_path && idx >= 0;
  return '<article class="tidy-item" data-tidy-idx="'+idx+'"><div class="tidy-line">'+tidyBadge(item.action)+'<strong>'+escHtml(label)+'</strong></div>'+
    '<div>'+escHtml(item.source_name)+'</div>'+
    (dest?'<div class="tidy-dest">→ '+escHtml(dest)+'</div>':'')+
    (item.target_dir?'<small>目标目录　'+escHtml(item.target_dir)+'</small>':'')+
    (!archive && library?'<small>匹配媒体库　'+escHtml(library)+'</small>':'')+
    '<small>'+escHtml(item.reason)+'</small>'+
    (canManual ? '<div class="tidy-item-actions"><button type="button" class="btn ghost" onclick="openTidyManual('+idx+')">手动指认归档</button></div>' : '')+
    '</article>';
}
function closeTidyManual() {
  const dlg = document.getElementById('tidyManualModal');
  if (dlg && dlg.open) dlg.close();
  tidyManualTarget = null;
  tidyManualHits = [];
  tidyManualPicked = null;
}
function openTidyManual(idx) {
  const item = lastTidyItems[idx];
  const dlg = document.getElementById('tidyManualModal');
  if (!item || !item.source_path || !dlg) return;
  tidyManualTarget = { idx, item };
  tidyManualHits = [];
  tidyManualPicked = null;
  document.getElementById('tmSourceName').textContent = '源文件：' + item.source_path;
  const guessKind = item.media_type === 'tv' || (item.episode && item.episode !== 'MOVIE') ? 'tv' : 'movie';
  document.getElementById('tmKind').value = guessKind;
  document.getElementById('tmQuery').value = item.title || item.source_name.replace(/\.[^.]+$/, '');
  document.getElementById('tmSeason').value = item.parsed_season || 1;
  document.getElementById('tmEpisode').value = item.parsed_episode || '';
  document.getElementById('tmTvRow').hidden = guessKind !== 'tv';
  document.getElementById('tmResults').replaceChildren();
  const hint = document.getElementById('tmPickedHint');
  hint.hidden = true; hint.textContent = '';
  document.getElementById('tmError').textContent = '';
  document.getElementById('tmSubmitBtn').disabled = true;
  const libSel = document.getElementById('tmLib');
  libSel.replaceChildren();
  const autoOpt = document.createElement('option');
  autoOpt.value = ''; autoOpt.textContent = '自动匹配媒体库（推荐）';
  libSel.append(autoOpt);
  for (const lb of (state.libraries || [])) {
    const opt = document.createElement('option');
    opt.value = String(lb.id);
    opt.textContent = lb.name + (lb.kind === 'tv' ? '（剧集）' : lb.kind === 'movie' ? '（电影）' : '');
    libSel.append(opt);
  }
  if (item.library_id) libSel.value = String(item.library_id);
  document.getElementById('tmKind').onchange = () => {
    document.getElementById('tmTvRow').hidden = document.getElementById('tmKind').value !== 'tv';
  };
  if (typeof dlg.showModal === 'function' && !dlg.open) dlg.showModal();
  document.getElementById('tmQuery').focus();
}
async function searchTidyManualTmdb() {
  const q = document.getElementById('tmQuery').value.trim();
  const kind = document.getElementById('tmKind').value;
  const box = document.getElementById('tmResults');
  const errEl = document.getElementById('tmError');
  const btn = document.getElementById('tmSearchBtn');
  errEl.textContent = '';
  if (!q) { errEl.textContent = '请先输入片名'; return; }
  btn.disabled = true;
  box.textContent = '正在搜索 TMDB…';
  try {
    const res = await api('/search-title', { body: { query: q, kind } });
    const hits = Array.isArray(res.titles) ? res.titles : (Array.isArray(res.items) ? res.items : (Array.isArray(res) ? res : []));
    tidyManualHits = hits;
    tidyManualPicked = null;
    document.getElementById('tmPickedHint').hidden = true;
    document.getElementById('tmSubmitBtn').disabled = true;
    box.replaceChildren();
    if (!hits.length) { box.textContent = '未找到匹配作品，请换个关键词重试'; return; }
    hits.slice(0, 10).forEach((h, i) => {
      const b = document.createElement('button');
      b.type = 'button';
      b.className = 'tm-hit';
      const left = document.createElement('span');
      left.textContent = (h.title || h.name || '未命名') + (h.year ? ` (${h.year})` : '');
      const right = document.createElement('small');
      right.textContent = (h.media_type === 'tv' ? '剧集' : '电影') + ' · TMDB ' + h.tmdb_id;
      b.append(left, right);
      b.onclick = () => pickTidyManualHit(i);
      box.append(b);
    });
  } catch (e) {
    box.replaceChildren();
    errEl.textContent = '搜索失败：' + e.message;
  } finally {
    btn.disabled = false;
  }
}
function pickTidyManualHit(i) {
  const h = tidyManualHits[i];
  if (!h) return;
  tidyManualPicked = h;
  document.querySelectorAll('#tmResults .tm-hit').forEach((el, idx) => el.classList.toggle('selected', idx === i));
  const kind = h.media_type === 'tv' ? 'tv' : 'movie';
  document.getElementById('tmKind').value = kind;
  document.getElementById('tmTvRow').hidden = kind !== 'tv';
  const hint = document.getElementById('tmPickedHint');
  hint.textContent = '已选：' + (h.title || h.name) + (h.year ? ` (${h.year})` : '') + ' · TMDB ' + h.tmdb_id;
  hint.hidden = false;
  document.getElementById('tmError').textContent = '';
  document.getElementById('tmSubmitBtn').disabled = false;
}
async function submitTidyManualArchive() {
  if (!tidyManualTarget || !tidyManualPicked) return;
  const errEl = document.getElementById('tmError');
  const btn = document.getElementById('tmSubmitBtn');
  errEl.textContent = '';
  const mediaType = tidyManualPicked.media_type === 'tv' ? 'tv' : 'movie';
  const body = {
    source_path: tidyManualTarget.item.source_path,
    tmdb_id: Number(tidyManualPicked.tmdb_id),
    media_type: mediaType,
    title: tidyManualPicked.title || tidyManualPicked.name,
  };
  if (tidyManualPicked.year) body.year = Number(tidyManualPicked.year);
  if (mediaType === 'tv') {
    const s = Number(document.getElementById('tmSeason').value || 1);
    const e = Number(document.getElementById('tmEpisode').value || 0);
    if (!e || e < 1) { errEl.textContent = '剧集归档请填写有效集号'; return; }
    body.season = s;
    body.episode = e;
  }
  const libVal = document.getElementById('tmLib').value;
  if (libVal) body.library_id = Number(libVal);
  btn.disabled = true;
  try {
    const res = await api('/auto-tidy/manual-archive', { method: 'POST', body });
    const updated = {
      ...tidyManualTarget.item,
      action: 'archive',
      title: body.title,
      tmdb_id: body.tmdb_id,
      library_id: res.library_id,
      library_name: res.library_name || '',
      target_dir: res.target_dir || '',
      target_name: res.target_name || '',
      reason: '手动指认已归档' + (res.strm_triggered ? ' · 已联动 STRM' : ''),
    };
    lastTidyItems[tidyManualTarget.idx] = updated;
    const card = document.querySelector('#tidyResults [data-tidy-idx="'+tidyManualTarget.idx+'"]');
    if (card) card.outerHTML = tidyItem(updated, tidyManualTarget.idx);
    closeTidyManual();
    toast('手动归档成功' + (res.strm_triggered ? '，已联动 115 STRM 增量同步' : ''));
    await refreshTidyStatus();
  } catch (e) {
    errEl.textContent = '归档失败：' + e.message;
  } finally {
    btn.disabled = false;
  }
}
async function resetTidyHashes(button) {
  if (!await uiConfirm('清空 SHA1 指纹缓存？云盘文件和整理历史会保留。', { title: '清空指纹缓存', danger: true })) return;
  button.disabled=true;
  try {
    await api('/auto-tidy/reset-sha1',{method:'POST'});
    document.getElementById('tidyResults').textContent='指纹缓存已清空，请重新预演';
    await refreshTidyStatus();
  } catch { toast('请刷新后检查指纹缓存状态'); }
  finally { button.disabled=false; }
}
let tidyStatusRev=0;
async function refreshTidyStatus() {
  const token=++tidyStatusRev;
  const data = await api('/auto-tidy/status');
  if (token!==tidyStatusRev) return;
  document.getElementById('tidyCacheCount').textContent = data.sha1_cache_count ?? 0;
  document.getElementById('tidyState').textContent = data.running ? '整理中' : data.enabled ? '定时已开启' : '定时已关闭';
  const tidyPill = document.getElementById('cmsTidyLight');
  if (tidyPill) {
    const cnt = Number(data.sha1_cache_count || 0);
    tidyPill.textContent = '云端整理 · ' + (data.running ? '整理中' : data.enabled ? '定时中' : '手动') + (cnt ? ' (' + cnt + ' SHA1)' : '');
    tidyPill.classList.toggle('live', Boolean(data.enabled || data.running));
    elById('startTidy').textContent=tidyPill.textContent;
  }
  document.getElementById('tidyHistory').innerHTML = data.history.slice(0, 8).map(row =>
    '<div class="tidy-line">'+fmtTime(row.time)+Object.entries(row.counts).map(([k,v])=>tidyBadge(k,v)).join('')+
    (row.cleaned_empty_dirs?'清理空目录 '+Number(row.cleaned_empty_dirs)+' 个':'')+
    (row.ignored_small?'忽略小视频 '+Number(row.ignored_small)+' 项':'')+(row.scan_failures?'定向扫描失败':'')+(Object.keys(row.counts).length?'':'没有待处理项')+'</div>'
  ).join('') || '<p class="hint">暂无执行记录</p>';
}
const tidyListKeys = ['genres','countries','keywords'];
function addTidyRule(rule) {
  const rows=document.getElementById('tidyRules');
  const form=document.getElementById('tidyForm');
  if (rows.children.length>=50) return toast('最多添加 50 条规则');
  const row=document.getElementById('tidyRuleTemplate').content.firstElementChild.cloneNode(true);
  for (const field of row.querySelectorAll('[data-rule]')) {
    const key=field.dataset.rule;
    if (tidyListKeys.includes(key)) {
      // Retain legacy JSON terms containing commas when the field hasn't changed.
      field.originalTerms=rule?.[key] || [];
      field.value=field.originalTerms.join('，');
    } else if (rule?.[key]) field.value=rule[key];
  }
  row.querySelector('.tidy-remove').onclick=()=>{row.remove();markTidyDirty();};
  row.querySelector('.tidy-up').onclick=()=>{
    if (row.previousElementSibling) rows.insertBefore(row,row.previousElementSibling);
    markTidyDirty();
  };
  rows.append(row);
  if (!rule) {
    markTidyDirty();
    row.querySelector('input').focus();
  }
}
function readTidyRules() {
  return Array.from(document.querySelectorAll('#tidyRules .tidy-rule'),row=>{
    const rule={};
    for (const field of row.querySelectorAll('[data-rule]')) {
      const key=field.dataset.rule;
      const value=field.value.trim();
      if (tidyListKeys.includes(key)) {
        rule[key]=value===field.originalTerms.join('，') ? field.originalTerms : value.split(/[,，]/).map(s=>s.trim()).filter(Boolean);
      } else rule[key]=value;
    }
    return rule;
  });
}
let tidyLoad, tidyRevision=0;
function markTidyDirty() {
  elById('tidyForm').dataset.dirty='1';
  tidyRevision++;
  syncPageAction();
}
function loadTidy() {
  if (!tidyLoad) tidyLoad=readTidy().finally(()=>{tidyLoad=null;syncPageAction();});
  syncPageAction();
  return tidyLoad;
}
async function readTidy() {
  const revision=tidyRevision;
  const form = document.getElementById('tidyForm');
  try {
    if (!form.dataset.dirty) {
      const cfg = await api('/auto-tidy/config');
      if (revision!==tidyRevision || form.dataset.dirty) { await refreshTidyStatus(); return; }
      for (const el of form.elements) {
        if (!el.name) continue;
        if (el.type==='checkbox') el.checked=cfg[el.name];
        else el.value=cfg[el.name];
      }
      document.getElementById('tidyRules').replaceChildren();
      (cfg.category_rules || []).forEach(addTidyRule);
      form.hidden=false;
    }
    await refreshTidyStatus();
  } catch { toast('整理设置读取失败，请重新读取'); }
}
async function tidyAction(action) {
  const form = document.getElementById('tidyForm');
  const output = document.getElementById('tidyResults');
  if (action!=='save' && form.dataset.dirty) return toast('请先保存整理设置');
  if (action==='run' && !await uiConfirm('将按已保存设置移动视频与字幕，继续整理？', { title: '执行云端整理' })) return;
  for (const el of form.elements) el.disabled=true;
  syncPageAction();
  output.textContent='处理中…';
  try {
    if (action==='save') {
      const body={};
      for (const el of form.elements) {
        if (!el.name) continue;
        body[el.name]=el.type==='checkbox'?el.checked:el.type==='number'?el.valueAsNumber:el.value.trim();
      }
      body.category_rules=readTidyRules();
      await api('/auto-tidy/config',{method:'PUT',body});
      delete form.dataset.dirty;
      output.textContent='整理设置已保存';
    } else {
      const data=await api('/auto-tidy/'+action,{method:'POST'});
      lastTidyItems = (Array.isArray(data.items) ? data.items : []).map((it) => {
        if (action === 'run' && it.action === 'redundant' && it.target_dir && it.target_name) {
          return { ...it, source_path: String(it.target_dir).replace(/\/+$/, '') + '/' + String(it.target_name) };
        }
        return { ...it };
      });
      output.innerHTML=(action==='run'?'本次整理':'只读预演')+' · '+lastTidyItems.length+' 项 · 忽略小视频 '+
        Number(data.ignored_small || 0)+' 项'+
        (action==='run'?' · 清理空目录 '+Number(data.cleaned_empty_dirs || 0)+' 个':'')+
        (action==='run' && data.strm_triggered?' · 已联动 115 STRM 增量同步':'')+lastTidyItems.map((it, idx)=>tidyItem(it, idx)).join('');
    }
    await refreshTidyStatus();
  } catch (err) { output.textContent=err.message; }
  finally { for (const el of form.elements) el.disabled=false; syncPageAction(); }
}

function fmtTime(ts) {
  return ts ? new Date(ts * 1000).toLocaleString("zh-CN", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hour12: false }) : "未检查";
}

function jsArg(v) { return escHtml(JSON.stringify(String(v))); }
function escHtml(v) {
  return String(v == null ? "" : v)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function formatEpTag(ep) {
  const s = String(ep == null ? "" : ep).trim();
  if (!s) return "";
  if (/^[Ss]\d+[Ee]\d+$/i.test(s)) return s.toUpperCase();
  if (/^[Ee]\d+$/i.test(s)) return s.toUpperCase();
  if (/^\d+$/.test(s)) return "E" + s.padStart(2, "0");
  return s;
}

function sortEpTags(eps) {
  return (eps || []).slice().sort((a, b) => {
    const sa = formatEpTag(a);
    const sb = formatEpTag(b);
    return sa.localeCompare(sb, undefined, { numeric: true });
  });
}

function newSubscription() {
  clearPick();
  setAddMode('search');
  showView('add');
  elById('qInput').select();
}

let settingsReady = false;
let savedCleanupMode = 'keep_isolated';
let lastSettings = null;
let currentView='subs';
function pageAction() {
  const proxy=(label,id)=>[label,()=>elById(id).click(),elById(id).disabled];
  if (currentView==='strm') {
    if (p115ActiveTab==='share') return proxy('添加分享','p115ShareAddBtn');
    if (p115ActiveTab==='sync') return proxy('增量同步','p115BtnIncr');
    if (p115ActiveTab==='account') return proxy('检测账号','checkAccount');
    if (p115ActiveTab==='files') return proxy('打开目录','browseRoot');
    return ['刷新日志',()=>refreshP115Logs(),!p115Config];
  }
  if (currentView==='tidy') {
    const form=elById('tidyForm');
    if (form.hidden) return [tidyLoad?'读取中…':'重新读取',loadTidy,!!tidyLoad];
    return form.dataset.dirty ? proxy('保存设置','tidySave') : proxy('只读预演','tidyPreview');
  }
  if (currentView==='bridge') return ['刷新列表',loadMcBridge];
  if (currentView==='tg') return ['搜频道历史',()=>loadTgCache(true)];
  if (currentView==='add') return picked ? proxy(elById('dockSubmitBtn').textContent,'dockSubmitBtn') : ['搜索影片',searchTmdb];
  if (currentView==='sources') return ['七项体检',()=>{toggleHealth(true);return checkHealth();},elById('healthButton').disabled];
  if (currentView==='cfg') return ['保存设置',()=>saveSettings(),!settingsReady];
  return ['新建追更',newSubscription];
}
function syncPageAction() {
  const btn=elById('pageAction');
  if (!btn) return;
  const [label,,disabled]=pageAction();
  btn.textContent=label;
  btn.disabled=!!disabled;
}
async function runPageAction() {
  const [,run,disabled]=pageAction();
  if (disabled) return;
  if (currentView==='tidy') elById('tidyPanel').open=true;
  try { await run(); } catch(e) { toast(e.message); }
  finally { syncPageAction(); }
}
function toggleHealth(open=elById('statusPanel').hidden) {
  elById('statusPanel').hidden=!open;
  elById('statusToggle').setAttribute('aria-expanded',String(open));
  elById('statusToggle').textContent=open?'全部状态 ▴':'全部状态 ▾';
}
function renderAttention() {
  const list=elById('statusIssues');
  list.replaceChildren();
  let count=0;
  function issue(label,run,n=1) {
    count+=n;
    const b=document.createElement('button');
    b.className='btn danger'; b.textContent=label; b.onclick=run; list.append(b);
  }
  const pending=state.pending_inbox?.length;
  if (pending) issue('收件箱待确认 '+pending,()=>showView('subs'),pending);
  if (elById('cmsP115Light').classList.contains('failed')) issue('检查 115 会话',()=>openStrmView('account'));
  if (cd2Status==='检测失败') issue('检查 CD2 连接',()=>showView('cfg'));
  for (const node of document.querySelectorAll('#healthSummary .failed, #sourceBadges .failed, #companionChips .failed, #re0Meter.failed')) {
    issue(node.textContent,()=>node.matches('button')?node.click():showView('sources'));
  }
  for (const [key,r] of Object.entries(readings)) {
    if (key!=='account' && r.failed) issue(statusNames[key]+'读取失败',()=>openStrmView(key));
  }
  const btn=elById('attention'); btn.textContent='需处理 '+count; btn.classList.toggle('failed',!!count);
}
function toggleMobileMore(force) {
  const menu = elById('mobileMoreMenu');
  const btn = elById('navMore');
  if (!menu || !btn) return;
  const open = typeof force === 'boolean' ? force : menu.hidden;
  menu.hidden = !open;
  btn.setAttribute('aria-expanded', String(open));
}
async function showView(name) {
  currentView=name;
  toggleHealth(false);
  toggleMobileMore(false);
  for (const v of ['subs','strm','tidy','bridge','add','sources','cfg','tg']) {
    const key=v[0].toUpperCase()+v.slice(1);
    const viewEl=elById('view'+key);
    if (viewEl) viewEl.classList.toggle('active',v===name);
    const tab=elById('nav'+key);
    if (!tab) continue;
    const active=v===(name==='tg'?'add':name);
    tab.classList.toggle('active',active);
    if (active) tab.setAttribute('aria-current','page');
    else tab.removeAttribute('aria-current');
  }
  const moreBtn = elById('navMore');
  if (moreBtn) {
    const inMore = ['add','tg','sources','cfg'].includes(name);
    moreBtn.classList.toggle('active', inMore);
    if (inMore) moreBtn.setAttribute('aria-current', 'page');
    else moreBtn.removeAttribute('aria-current');
  }
  document.querySelectorAll('#mobileMoreMenu [data-more-view]').forEach((b) => {
    b.classList.toggle('active', b.dataset.moreView === name);
  });
  if (name!=='add') clearPick();
  if (name!=='sources') resetImport();
  syncPageAction();
  if (name==='strm') {
    setStrmTab(p115ActiveTab,false);
    await loadP115Hub(false);
  }
  if (name==='tidy') {
    const tp = elById('tidyPanel');
    if (tp) tp.open = true;
    await loadTidy();
  }
  if (['cfg','sources'].includes(name)) {
    try { await loadSettings(); } catch(e) { toast('设置读取失败 · '+e.message); }
    if (name==='sources') {
      loadRe0Account(false);
      applyCompactSourceFolds();
    }
    if (name==='cfg') loadCompanionPlugins(false);
  }
  if (name==='bridge') {
    try { await loadMcBridge(); } catch(e) { toast('MC 订阅读取失败 · '+e.message); }
  }
  if (name==='tg') await loadTgCache();
  if (name==='add') elById('qInput').focus();
  syncPageAction();
}


function setAddMode(mode) {
  addMode = mode;
  syncPageAction();
  document.getElementById("pillSearch").classList.toggle("active", mode === "search");
  document.getElementById("pillLink").classList.toggle("active", mode === "link");
  document.getElementById("linkFields").classList.toggle("show", mode === "link");
}

function renderRoutePreviewHtml(data, isManual) {
  if (!data) return "";
  const libName = data.library_name || (data.library_id ? `库 #${data.library_id}` : "未匹配到媒体库");
  let badgeCls = "badge-warn";
  let badgeText = "回落默认库";
  if (isManual) {
    badgeCls = "badge-anime";
    badgeText = "手动指定";
  } else if (data.route_matched === true) {
    badgeCls = "badge-ok";
    badgeText = "命中收藏范围";
  } else if (!data.library_id) {
    badgeCls = "badge-err";
    badgeText = "无可用库";
  }
  const dest = data.cd2_dest_dir || data.mc_entry_path || "";
  const warn = data.warning || "";
  return `
    <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;width:100%">
      <span class="badge ${badgeCls}">${escHtml(badgeText)}</span>
      <strong style="font-size:12.5px">目标库：${escHtml(libName)}</strong>
      ${data.route_reason ? `<span style="color:var(--text-muted)">${escHtml(data.route_reason)}</span>` : ""}
    </div>
    ${dest ? `<div style="margin-top:4px">落盘路径：<span class="route-path">${escHtml(dest)}</span></div>` : ""}
    ${warn ? `<div class="route-warn">⚠️ ${escHtml(warn)}</div>` : ""}`;
}

async function refreshDockRoutePreview() {
  const box = document.getElementById("dockRoutePreview");
  if (!box || !picked) {
    if (box) box.style.display = "none";
    return;
  }
  const title = picked.title || picked.name || "";
  const kind = picked.media_type === "movie" ? "movie" : "tv";
  const libVal = document.getElementById("libSelect").value;
  const season = Number(document.getElementById("seasonNum").value || 1);
  box.style.display = "block";
  box.innerHTML = `<span style="color:var(--text-faint)">正在预演 MovieClaw 分库与落盘路径...</span>`;
  try {
    const data = await api("/preview-route", {
      body: {
        title,
        kind,
        year: picked.year || picked.release_year ? Number(picked.year || picked.release_year) : null,
        tmdb_id: picked.tmdb_id || picked.external_id || picked.id ? Number(picked.tmdb_id || picked.external_id || picked.id) : null,
        library_id: libVal ? Number(libVal) : null,
        season: Math.max(1, Math.min(99, season)),
      },
    });
    box.innerHTML = renderRoutePreviewHtml(data, Boolean(libVal));
  } catch (e) {
    box.innerHTML = `<div class="route-warn">路径预演失败：${escHtml(e.message)}</div>`;
  }
}

async function refreshDetailRoutePreview(subId) {
  const box = document.getElementById("sdRoutePreview");
  const s = (state.subscriptions || []).find(x => x.id === subId);
  if (!box || !s) return;
  const libEl = document.getElementById("sdLib");
  const seasonEl = document.getElementById("sdSeason");
  const libVal = libEl ? libEl.value : "";
  const season = seasonEl ? Number(seasonEl.value || s.season || 1) : Number(s.season || 1);
  box.style.display = "block";
  box.innerHTML = `<span style="color:var(--text-faint)">正在预演落盘路径...</span>`;
  try {
    const data = await api("/preview-route", {
      body: {
        title: s.title,
        kind: s.kind || "tv",
        year: s.year || null,
        tmdb_id: s.tmdb_id || null,
        library_id: libVal ? Number(libVal) : null,
        season: Math.max(1, Math.min(99, season)),
      },
    });
    box.innerHTML = renderRoutePreviewHtml(data, Boolean(libVal));
  } catch (e) {
    box.innerHTML = `<div class="route-warn">路径预演失败：${escHtml(e.message)}</div>`;
  }
}

function fmtBytes(bytes) {
  const n = Number(bytes) || 0;
  if (n <= 0) return "";
  if (n >= 1073741824) return (n / 1073741824).toFixed(2) + " GB";
  return Math.max(1, Math.round(n / 1048576)) + " MB";
}

function extractVisualSpecs(text) {
  const s = String(text || "");
  const out = [];
  const rules = [
    [/\b(?:2160p|4k|uhd)\b/i, "4K"],
    [/\b1080p\b/i, "1080P"],
    [/\b720p\b/i, "720P"],
    [/\bremux\b/i, "REMUX"],
    [/\b(?:blu-?ray|bdrip|bdremux)\b/i, "BluRay"],
    [/\bweb-?dl\b/i, "WEB-DL"],
    [/\b(?:dovi|dolby\s*vision|\bdv\b)\b/i, "杜比视界"],
    [/\bhdr(?:10\+?)?\b/i, "HDR"],
    [/(?:中字|简繁|双语|简体|繁体|国语|特效字幕|chs|cht)/i, "中字"],
  ];
  for (const [re, label] of rules) {
    if (re.test(s) && !out.includes(label)) out.push(label);
  }
  return out;
}

const inboxDrafts = Object.create(null);
const inboxSourceLabels = { deliver: "外部投递", inbox: "收件箱", manual: "手动分享" };

function inboxSourceLabel(src) {
  const key = String(src || "").trim().toLowerCase();
  if (!key) return "来源未知";
  return providerLabels[key] || inboxSourceLabels[key] || String(src).trim();
}

function seasonEpisodeCount(sub, seasonNum) {
  const sn = "S" + String(Number(seasonNum || sub.season) || 1).padStart(2, "0");
  const episodes = new Set((sub.landed_episodes || []).map(formatEpTag)
    .filter(tag => tag.startsWith(sn + "E") || /^E\d+$/.test(tag))
    .map(tag => Number(tag.split("E")[1]))
    .filter(n => Number.isFinite(n) && n > 0));
  return episodes.size;
}

function seasonEpisodeScores(sub, seasonNum) {
  const sn = "S" + String(Number(seasonNum || sub.season) || 1).padStart(2, "0");
  return Object.entries(sub.episode_scores || {})
    .filter(([k, v]) => {
      if (!v || typeof v !== "object") return false;
      if ((sub.kind || "tv") !== "tv") return true;
      const tag = formatEpTag(k);
      return tag.startsWith(sn + "E") || /^E\d+$/.test(tag);
    })
    .map(([, v]) => v);
}

function resolveInboxValues(it) {
  const cands = it.candidates || [];
  const draft = inboxDrafts[it.id] || null;
  const defaultIdx = cands.length === 1 ? 0 : -1;
  const pickedIdx = (draft && "candidate_idx" in draft)
    ? draft.candidate_idx
    : (inboxSelections[it.id] != null ? inboxSelections[it.id] : defaultIdx);
  const selCand = pickedIdx >= 0 && pickedIdx < cands.length ? cands[pickedIdx] : null;
  const has = (k) => Boolean(draft && Object.prototype.hasOwnProperty.call(draft, k));
  const rawSeason = has("season") ? draft.season : (it.guessed_season || 1);
  const numSeason = Number(rawSeason);
  const season = Number.isFinite(numSeason) && numSeason >= 1 ? Math.min(99, Math.floor(numSeason)) : 1;
  return {
    pickedIdx,
    selCand,
    title: has("title") ? String(draft.title) : String((selCand && selCand.title) || it.guessed_title || ""),
    kind: has("kind") ? String(draft.kind) : String((selCand && selCand.media_type) || it.guessed_kind || "tv"),
    year: has("year") ? String(draft.year) : String((selCand && selCand.year) || it.guessed_year || ""),
    tmdb_id: has("tmdb_id") ? String(draft.tmdb_id) : String((selCand && selCand.tmdb_id) || it.tmdb_id || ""),
    season,
    season_raw: has("season_raw") ? String(draft.season_raw) : String(season),
    library_id: has("library_id") ? String(draft.library_id) : (it.library_id != null ? String(it.library_id) : ""),
    is_anime: has("is_anime") ? Boolean(draft.is_anime) : Boolean(selCand && selCand.is_anime),
  };
}

function matchCloudSubForInbox(it, selCand, targetKind, targetSeason, targetTmdb) {
  const subs = state.subscriptions || [];
  if (it.sub_id || it.subscription_id) {
    const byId = subs.find(s => s.id === (it.sub_id || it.subscription_id));
    if (byId) return { status: "matched", sub: byId };
  }
  const cands = it.candidates || [];
  const tmdb = String(targetTmdb == null ? "" : targetTmdb).trim();
  if (cands.length > 1 && !selCand && !tmdb) {
    return { status: "unselected", sub: null };
  }
  if (!tmdb) {
    return { status: "no_tmdb", sub: null };
  }
  const kind = targetKind || (selCand && selCand.media_type) || it.guessed_kind || "tv";
  const sameWork = subs.filter(s => s.tmdb_id && String(s.tmdb_id) === tmdb && (s.kind || "tv") === kind);
  if (!sameWork.length) {
    return { status: "none", sub: null };
  }
  if (kind === "tv") {
    const sn = Number(targetSeason || 1);
    const sameSeason = sameWork.filter(s => Number(s.season || 1) === sn);
    if (!sameSeason.length) {
      const seasons = [...new Set(sameWork.map(s => Number(s.season || 1)))].sort((a, b) => a - b);
      return { status: "other_season", sub: null, seasons };
    }
    if (sameSeason.length > 1) {
      return { status: "ambiguous", sub: null };
    }
    return { status: "matched", sub: sameSeason[0] };
  }
  if (sameWork.length > 1) {
    return { status: "ambiguous", sub: null };
  }
  return { status: "matched", sub: sameWork[0] };
}

function renderInboxExistingColHtml(it, vals) {
  const match = matchCloudSubForInbox(it, vals.selCand, vals.kind, vals.season, vals.tmdb_id);
  const cloudSub = match.sub;
  let cloudHeaderTag = "无匹配订阅";
  let cloudSummaryHtml = `<div style="color:var(--text-faint)">云端暂无同片同季订阅 · 确认后将按新条目入库</div>`;
  if (match.status === "unselected") {
    cloudHeaderTag = "待选择作品";
    cloudSummaryHtml = `<div style="color:var(--warn)">待选择目标作品 · 存在同名冲突，不自动对比</div>`;
  } else if (match.status === "ambiguous") {
    cloudHeaderTag = "存在同名冲突";
    cloudSummaryHtml = `<div style="color:var(--warn)">云端存在多条同片同季订阅 · 存在同名冲突，不自动对比</div>`;
  } else if (match.status === "no_tmdb") {
    cloudHeaderTag = "未定 TMDB";
    cloudSummaryHtml = `<div style="color:var(--text-faint)">未确定 TMDB ID · 不按同名自动对比</div>`;
  } else if (match.status === "other_season") {
    cloudHeaderTag = "跨季不混比";
    cloudSummaryHtml = `<div style="color:var(--text-muted)">云端仅存在第 ${escHtml((match.seasons || []).join(" / "))} 季订阅，与当前第 ${vals.season} 季不同，不自动对比</div>`;
  } else if (cloudSub) {
    cloudHeaderTag = "已精确匹配";
    const scores = seasonEpisodeScores(cloudSub, vals.season);
    const bestScore = scores.slice().sort((a, b) => (Number(b.score) || 0) - (Number(a.score) || 0))[0] || null;
    const cloudSpecs = bestScore ? extractVisualSpecs([bestScore.resolution, bestScore.source, ...(bestScore.specs || []), bestScore.name].filter(Boolean).join(" ")) : [];
    const cloudSize = bestScore ? fmtBytes(bestScore.size) : "";
    const landedCount = cloudSub.kind === "tv" ? seasonEpisodeCount(cloudSub, vals.season) : (cloudSub.landed_files || []).length;
    cloudSummaryHtml = `
      <div style="font-weight:650;color:var(--text)">${escHtml(cloudSub.title)}${cloudSub.kind === "tv" ? ` · S${String(Number(cloudSub.season) || 1).padStart(2, "0")}` : " · 电影"}</div>
      <div class="compare-tags">
        <span class="badge badge-ok">已入库 ${landedCount}${cloudSub.kind === "tv" && cloudSub.total_episodes ? " / " + Number(cloudSub.total_episodes) + " 集" : (cloudSub.kind === "tv" ? " 集" : " 项")}</span>
        ${cloudSub.best_version ? '<span class="badge badge-gold">现有订阅：允许洗版</span>' : '<span class="badge badge-anime">现有订阅：仅补缺</span>'}
        ${cloudSpecs.map(sp => `<span class="diag-chip">${escHtml(sp)}</span>`).join("")}
        ${cloudSize ? `<span class="diag-chip tnum">${escHtml(cloudSize)}</span>` : ""}
      </div>`;
  }
  return `<div class="compare-col-head"><span>云端现有</span><span>${escHtml(cloudHeaderTag)}</span></div>${cloudSummaryHtml}`;
}

function getInboxFieldEl(prefix, itemId) {
  const id = `${prefix}${itemId}`;
  const el = document.getElementById(id);
  return el && el.id === id ? el : null;
}

function syncInboxDraftFromDom(itemId, opts = {}) {
  const it = (state.pending_inbox || []).find(x => x.id === itemId);
  if (!it) return null;
  const titleEl = getInboxFieldEl("inb_title_", itemId);
  const kindEl = getInboxFieldEl("inb_kind_", itemId);
  const yearEl = getInboxFieldEl("inb_year_", itemId);
  const tmdbEl = getInboxFieldEl("inb_tmdb_", itemId);
  const seasonEl = getInboxFieldEl("inb_season_", itemId);
  const libEl = getInboxFieldEl("inb_lib_", itemId);
  const animeEl = getInboxFieldEl("inb_anime_", itemId);
  if (!titleEl && !kindEl && !yearEl && !tmdbEl && !seasonEl && !libEl && !animeEl) {
    return inboxDrafts[itemId] || null;
  }
  const prev = inboxDrafts[itemId] || {};
  const vals = resolveInboxValues(it);
  const next = {
    ...prev,
    candidate_idx: "candidate_idx" in prev ? prev.candidate_idx : vals.pickedIdx,
    title: titleEl ? titleEl.value : vals.title,
    kind: kindEl ? kindEl.value : vals.kind,
    year: yearEl ? yearEl.value.trim() : vals.year,
    tmdb_id: tmdbEl ? tmdbEl.value.trim() : vals.tmdb_id,
    season_raw: seasonEl ? seasonEl.value : vals.season_raw,
    season: seasonEl ? Math.max(1, Math.min(99, Number(seasonEl.value || 1))) : vals.season,
    // Only an explicit change can clear a selection. A rebuilt select may read as empty.
    library_id: libEl && (opts.touchedLib || !vals.library_id) ? libEl.value : vals.library_id,
    is_anime: animeEl ? Boolean(animeEl.checked) : vals.is_anime,
  };
  if (opts.touchedLib) next.user_touched_lib = true;
  inboxDrafts[itemId] = next;
  return next;
}

function updateInboxDraft(itemId, refreshCompare = false, touchedLib = false) {
  const it = (state.pending_inbox || []).find(x => x.id === itemId);
  if (!it) return;
  syncInboxDraftFromDom(itemId, { touchedLib });
  if (touchedLib) renderInbox();
  if (refreshCompare) {
    const existingCol = getInboxFieldEl("inb_existing_", itemId);
    if (existingCol) {
      existingCol.innerHTML = renderInboxExistingColHtml(it, resolveInboxValues(it));
      return;
    }
    if (!touchedLib) renderInbox();
  }
}

function unavailableLibrary(id) {
  return Boolean(id) && (state.libraries_available === false ||
    !(state.libraries || []).some(l => String(l.id) === String(id)));
}

function missingLibraryOption(id) {
  return unavailableLibrary(id) ? '<option selected disabled value="' + escHtml(id) + '">库 #' +
    escHtml(id) + '（暂不可用，请刷新或重选）</option>' : '';
}

function renderInbox(syncDom = true) {
  const panel = document.getElementById("inboxPanel");
  if (!panel) return;
  const items = state.pending_inbox || [];
  const activeIds = new Set(items.map(it => it.id));
  for (const id of Object.keys(inboxDrafts)) {
    if (!activeIds.has(id)) delete inboxDrafts[id];
  }
  for (const id of Object.keys(inboxSelections)) {
    if (!activeIds.has(id)) delete inboxSelections[id];
  }
  if (syncDom) {
    for (const it of items) {
      syncInboxDraftFromDom(it.id);
    }
  }
  if (!items.length) {
    panel.classList.remove("show");
    panel.innerHTML = "";
    return;
  }
  const libs = state.libraries || [];
  const runBestVersion = Boolean(state.default_best_version);
  const confLabels = {
    ambiguous: { text: "同名 / 多候选歧义", cls: "badge-warn" },
    pack: { text: "多部合集包拦截", cls: "badge-err" },
    low: { text: "低置信度待确认", cls: "badge-warn" },
  };
  const libOptionsHtml = (selId) =>
    '<option value="">自动匹配媒体库</option>' + missingLibraryOption(selId) +
    libs.map(l => `<option value="${escHtml(l.id)}"${String(selId || "") === String(l.id) ? " selected" : ""}>${escHtml(l.name)} (${escHtml(l.kind)})</option>`).join("");

  panel.innerHTML = `
    <div class="inbox-head">
      ${!libs.length || items.some(it => unavailableLibrary(resolveInboxValues(it).library_id)) ?
        `<div class="library-alert" role="status">${escHtml(state.libraries_error || '部分目标库暂不可用，手选库已保留。请刷新或改选可用库。')}
        <button class="btn" id="refreshLibraries" onclick="refresh().catch(()=>toast('刷新失败，请稍后重试'))">刷新媒体库</button></div>` : ''}
      <div>
        <strong style="font-size:15px">待人工确认收件箱（${items.length}）</strong>
        <span style="font-size:12px;color:var(--text-muted);margin-left:8px">对照云端现有与本次入库执行策略，确认无误后再入库。</span>
      </div>
    </div>
    <div class="inbox-list">
    ${items.map(it => {
      if (it.source === 'auto_tidy') {
        return '<div class="inbox-item">'+escHtml(it.guessed_title)+' <button class="btn" onclick="dismissInboxItem('+jsArg(it.id)+')">知道了</button></div>';
      }
      const conf = confLabels[it.confidence] || { text: it.confidence || "待确认", cls: "badge-warn" };
      const cands = it.candidates || [];
      const vals = resolveInboxValues(it);
      const candText = [it.guessed_title, ...(it.snap_names || []), it.resolution, ...(it.quality || [])].filter(Boolean).join(" ");
      const candSpecs = extractVisualSpecs(candText);
      const candSize = fmtBytes(it.size);
      const candSrc = inboxSourceLabel(it.source);
      const maskBadge = it.password ? "口令已脱敏 (***)" : "原文已脱敏";
      const id = escHtml(it.id);

      return `
        <div class="inbox-item inbox-compare" id="inb_${id}">
          <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap">
            <div style="display:flex;align-items:center;gap:7px;flex-wrap:wrap">
              <span class="badge ${conf.cls}">${escHtml(conf.text)}</span>
              <strong style="font-size:14px">${escHtml(it.guessed_title || "未命名资源")}</strong>
              <span class="tg-badge">${escHtml((it.link_type || "115").toUpperCase())}</span>
              <span class="badge badge-ok">${escHtml(maskBadge)}</span>
              <span class="tnum" style="font-size:11.5px;color:var(--text-faint)">${fmtTime(it.created_at)}</span>
            </div>
            <button type="button" class="btn danger inbox-dismiss-btn" onclick="dismissInboxItem(${jsArg(it.id)})">忽略</button>
          </div>
          ${it.reason ? `<div style="font-size:12px;color:var(--warn)">${escHtml(it.reason)}</div>` : ""}
          <div class="inbox-compare-grid">
            <div class="compare-col existing" id="inb_existing_${id}">
              ${renderInboxExistingColHtml(it, vals)}
            </div>
            <div class="compare-col candidate">
              <div class="compare-col-head"><span>候选新源</span><span>来源 · ${escHtml(candSrc)}</span></div>
              <div class="compare-tags">
                ${runBestVersion ? '<span class="badge badge-err">本次允许洗版替换</span>' : '<span class="badge badge-ok">本次仅补缺不替换</span>'}
                ${candSpecs.length ? candSpecs.map(sp => `<span class="badge badge-anime">${escHtml(sp)}</span>`).join("") : '<span class="diag-chip">待解析规格</span>'}
                <span class="badge ${candSize ? "badge-gold" : "diag-chip"} tnum">${escHtml(candSize || "体积未知")}</span>
                ${it.password ? `<span class="diag-chip">提取码: ${escHtml(it.password)}</span>` : ""}
              </div>
              ${runBestVersion ? '<div class="inbox-policy-warn">⚠️ 全局默认洗版已开启：本次确认入库若画质/体积更高，可能替换并删除云端同集旧文件。</div>' : ""}
              <div class="tg-url" title="${escHtml(it.url || "")}">${escHtml(it.url || "无直链预览")}</div>
              ${(it.snap_names && it.snap_names.length) ? `<div style="font-size:11.5px;color:var(--text-muted)">文件预览：${escHtml(it.snap_names.slice(0, 4).join(" / "))}</div>` : ""}
            </div>
          </div>
          ${cands.length ? `
            <div class="inbox-cands">
              ${cands.map((c, ci) => `
                <button type="button" class="inbox-cand${vals.pickedIdx === ci ? " active" : ""}" onclick="pickInboxCand(${jsArg(it.id)}, ${ci})">
                  <span>${escHtml(c.title || "未命名")}</span>
                  <span style="color:var(--text-faint)">${escHtml(c.year || "")}</span>
                  <span class="badge ${c.is_anime ? "badge-anime" : "badge-ok"}">${c.is_anime ? "动漫" : (c.media_type === "movie" ? "电影" : "剧集")}</span>
                  ${c.tmdb_id ? `<span style="font-size:10.5px;color:var(--text-faint)">TMDB ${escHtml(c.tmdb_id)}</span>` : ""}
                </button>`).join("")}
            </div>` : ""}
          <div class="inbox-controls">
            <input class="inb-w-title" id="inb_title_${id}" value="${escHtml(vals.title)}" placeholder="确认片名" oninput="updateInboxDraft(${jsArg(it.id)}, false)" onchange="updateInboxDraft(${jsArg(it.id)}, false)">
            <select class="inb-w-kind" id="inb_kind_${id}" onchange="updateInboxDraft(${jsArg(it.id)}, true)">
              <option value="tv"${vals.kind === "tv" ? " selected" : ""}>剧集</option>
              <option value="movie"${vals.kind === "movie" ? " selected" : ""}>电影</option>
            </select>
            <input class="inb-w-year" id="inb_year_${id}" type="number" value="${escHtml(vals.year)}" placeholder="年份" oninput="updateInboxDraft(${jsArg(it.id)}, false)" onchange="updateInboxDraft(${jsArg(it.id)}, false)">
            <input class="inb-w-tmdb" id="inb_tmdb_${id}" type="number" value="${escHtml(vals.tmdb_id)}" placeholder="TMDB ID" oninput="updateInboxDraft(${jsArg(it.id)}, true)" onchange="updateInboxDraft(${jsArg(it.id)}, true)">
            <input class="inb-w-season" id="inb_season_${id}" type="number" min="1" max="99" value="${escHtml(vals.season_raw)}" title="季号" oninput="updateInboxDraft(${jsArg(it.id)}, true)" onchange="updateInboxDraft(${jsArg(it.id)}, true)">
            <select class="inb-w-lib" id="inb_lib_${id}" onchange="updateInboxDraft(${jsArg(it.id)}, false, true)">${libOptionsHtml(vals.library_id)}</select>
            <label class="toggle-item" style="font-size:12px"><input type="checkbox" id="inb_anime_${id}"${vals.is_anime ? " checked" : ""} onchange="updateInboxDraft(${jsArg(it.id)}, false)"><span>动漫</span></label>
            <button type="button" class="btn primary" ${unavailableLibrary(vals.library_id) ? 'disabled' : ''} onclick="confirmInboxItem(${jsArg(it.id)})">确认入库</button>
          </div>
        </div>`;
    }).join("")}</div>`;
  panel.classList.add("show");
}

function pickInboxCand(itemId, idx) {
  const it = (state.pending_inbox || []).find(x => x.id === itemId);
  if (!it) return;
  for (const item of (state.pending_inbox || [])) {
    syncInboxDraftFromDom(item.id);
  }
  const prev = inboxDrafts[itemId] || {};
  const vals = resolveInboxValues(it);
  const cand = (it.candidates || [])[idx] || null;
  inboxSelections[itemId] = idx;
  const next = {
    ...prev,
    candidate_idx: idx,
    title: cand ? String(cand.title || it.guessed_title || "") : vals.title,
    kind: cand ? String(cand.media_type || it.guessed_kind || "tv") : vals.kind,
    year: cand ? String(cand.year || it.guessed_year || "") : vals.year,
    tmdb_id: cand ? String(cand.tmdb_id || "") : vals.tmdb_id,
    is_anime: cand ? Boolean(cand.is_anime) : vals.is_anime,
  };
  inboxDrafts[itemId] = next;
  renderInbox(false);
}

async function confirmInboxItem(itemId) {
  const it = (state.pending_inbox || []).find(x => x.id === itemId);
  if (!it) return;
  syncInboxDraftFromDom(itemId);
  const vals = resolveInboxValues(it);
  const title = vals.title.trim();
  if (unavailableLibrary(vals.library_id)) return toast('当前所选目标库暂不可用，请刷新媒体库列表或改选可用库后再确认');
  if (!title) return toast("请填写确认片名");
  const expectedBestVersion = Boolean(state.default_best_version);
  const libs = state.libraries || [];
  const libObj = vals.library_id ? libs.find(l => String(l.id) === String(vals.library_id)) : null;
  const targetLibLabel = vals.library_id ? (libObj ? libObj.name : `库 #${vals.library_id}`) : "自动匹配媒体库";
  if (expectedBestVersion && !await uiConfirm(`确认入库《${title}》？\n目标媒体库：${targetLibLabel}\n本次执行策略：允许洗版替换（全局默认洗版已开启，可能替换并删除云端同集低分旧文件）。是否继续？`, { title: '确认洗版入库', danger: true })) {
    return;
  }
  const tmdbVal = vals.tmdb_id.trim();
  const yearVal = vals.year.trim();
  try {
    toast(`正在确认入库《${title}》...`);
    await api(`/inbox/${encodeURIComponent(itemId)}/confirm`, {
      body: {
        title,
        kind: vals.kind || "tv",
        year: yearVal ? Number(yearVal) : null,
        tmdb_id: tmdbVal ? Number(tmdbVal) : null,
        poster_url: (vals.selCand && vals.selCand.poster_url) || "",
        is_anime: Boolean(vals.is_anime),
        library_id: vals.library_id ? Number(vals.library_id) : null,
        season: Math.max(1, Math.min(99, Number(vals.season || 1))),
        mode: it.mode || "oneshot",
        allow_multi_season: false,
        expected_best_version: expectedBestVersion,
      },
    });
    delete inboxSelections[itemId];
    delete inboxDrafts[itemId];
    toast(`已确认入库《${title}》`);
    await refresh();
  } catch (e) {
    toast("确认入库失败: " + e.message);
    if (e.status === 409 || String(e.message || "").includes("策略已变更")) {
      await refresh();
    }
  }
}

async function dismissInboxItem(itemId) {
  try {
    await api(`/inbox/${encodeURIComponent(itemId)}`, { method: "DELETE" });
    delete inboxSelections[itemId];
    delete inboxDrafts[itemId];
    toast("已移除待确认条目");
    await refresh();
  } catch (e) {
    toast("移除失败: " + e.message);
  }
}

function safePoster(value) {
  if (!value) return '';
  try {
    const u = new URL(value, location.origin);
    if (!['https:', 'http:'].includes(u.protocol) || u.username || u.password) return '';
    return u.href;
  } catch { return ''; }
}

function posterHue(title) {
  return [...String(title || "")].reduce((n, c) => (n * 31 + c.codePointAt(0)) % 360, 73);
}

function posterImage(value, title) {
  const url = safePoster(value);
  const hue = posterHue(title);
  const fallback = `<span class="fallback" style="--hue:${hue}">
    <svg viewBox="0 0 200 300" preserveAspectRatio="xMidYMid slice" aria-hidden="true">
      <circle cx="152" cy="58" r="42" fill="#ffe8b6" opacity=".16"/>
      <circle cx="152" cy="58" r="20" fill="#fff2d4" opacity=".24"/>
      <path d="M0 198L48 164L108 214L154 176L200 208V300H0Z" fill="#9bc5ff" opacity=".15"/>
      <path d="M0 232L64 192L134 242L200 184V300H0Z" fill="#050914" opacity=".52"/>
      <rect x="14" y="14" width="172" height="272" rx="10" fill="none" stroke="rgba(255,255,255,.14)" stroke-width="1"/>
    </svg>
    <b>${escHtml(title)}</b>
  </span>`;
  return fallback + (url ? `<img loading="lazy" referrerpolicy="no-referrer" src="${escHtml(url)}" alt="" onerror="this.remove()">` : '');
}

function renderWallSkeleton(count = 6) {
  return `<div class="skeleton-grid" aria-label="正在加载">${Array.from({ length: count }, () =>
    '<div class="skeleton-card"><div class="skeleton-poster"></div><div class="skeleton-line"></div><div class="skeleton-line short"></div></div>'
  ).join("")}</div>`;
}

function renderSubCard(s, libMap) {
  const tv = s.kind === 'tv', done = s.status === 'completed', paused = s.status === 'paused';
  const season = 'S' + String(Number(s.season) || 1).padStart(2,'0');
  const targets = new Set((s.target_episodes || []).map(Number));
  const seasonTotal = Math.max(0, Number(s.total_episodes) || 0);
  const targeted = tv && !seasonTotal && targets.size > 0;
  const episodes = new Set((s.landed_episodes || []).map(formatEpTag)
    .filter(tag => tag.startsWith(season + 'E') || /^E\d+$/.test(tag))
    .map(tag => Number(tag.split('E')[1]))
    .filter(n => !targeted || targets.has(n)));
  const total = tv ? seasonTotal || targets.size : 1;
  const count = tv ? episodes.size : Number(done || Boolean(s.landed_files?.length));
  const percent = total ? Math.min(100,100 * count / total) : 0;
  const progress = tv ? `已入库 ${count} / ${total || '未知'} 集` : (count ? '已入库' : '等待入库');
  const missingCount = tv && s.episode_summary && Number(s.episode_summary.missing_count) > 0 ? Number(s.episode_summary.missing_count) : 0;
  const tags = s.mode === 'share_watch' ? ['固定分享'] : s.mode === 'oneshot' ? ['单次转存'] :
    (s.providers?.length ? s.providers : state.enabled_providers || []).map(k => providerLabels[k] || k);
  const status = paused ? '已暂停' : done ? '已完成' : s.last_error ? '异常' : '追更中';
  const chipCls = s.last_error ? 'err' : done ? 'done' : paused ? 'paused' : '';
  const id = escHtml(s.id);
  const libName = libMap[s.library_id] || '';
  return `<article class="poster-card sub-card${activeSubId === s.id ? ' selected' : ''}" data-sub-id="${id}" onclick="openSubDetail(this.dataset.subId)">
    <label class="pick-card" onclick="event.stopPropagation()"><input type="checkbox" data-pick="${id}" aria-label="选择 ${escHtml(s.title)}" onchange="pickSubscription(this)"></label>
    <div class="poster-frame" role="button" tabindex="0" aria-label="查看 ${escHtml(s.title)}" onkeydown="if(event.target===event.currentTarget&&(event.key==='Enter'||event.key===' ')){event.preventDefault();openSubDetail(this.closest('[data-sub-id]').dataset.subId)}">
      ${posterImage(s.poster_url,s.title)}
      <span class="chip-wrap"><span class="chip-group"><span class="chip ${chipCls}"><span class="dot"></span>${status}</span></span></span>
      <div class="poster-overlay">
        <div class="poster-overlay-bar">
          <div class="progress-head tnum">
            <span>${tv ? season : '电影'} · ${escHtml(progress)}</span>
            ${missingCount ? `<span class="miss-pill">缺 ${missingCount} 集</span>` : (total ? `<span>${Math.round(percent)}%</span>` : '')}
          </div>
          <div class="track"><span style="width:${percent}%"></span></div>
        </div>
      </div>
    </div>
    <div class="sub-info">
      <h3 class="card-title" title="${escHtml(s.title)}">${escHtml(s.title)}</h3>
      <div class="card-meta tnum" title="${escHtml(libName)}">${libName ? escHtml(libName) + ' · ' : ''}${fmtTime(s.last_checked_at)}</div>
      <div class="tags">${tags.slice(0, 3).map(t=>`<span>${escHtml(t)}</span>`).join('')}${s.is_anime ? '<span>动漫</span>' : ''}</div>
      ${s.last_error ? `<p class="card-err" title="${escHtml(s.last_error)}">${escHtml(s.last_error)}</p>` : ''}
      <div class="sub-actions" data-sub-id="${id}" onclick="event.stopPropagation()">
        <button class="btn" onclick="checkOne(this.parentElement.dataset.subId)">检查</button>
        ${done ? '' : `<button class="btn" onclick="togglePause(this.parentElement.dataset.subId, this)">${paused?'恢复':'暂停'}</button>`}
        <button class="btn preview" onclick="simulate(this.parentElement.dataset.subId)">预演</button>
        <button class="btn" onclick="openSubDetail(this.parentElement.dataset.subId)">编辑</button>
      </div>
    </div>
  </article>`;
}

async function togglePause(id, button) {
  const sub = state.subscriptions.find(s=>s.id===id);
  if (!sub) return;
  button.disabled = true;
  const status = sub.status==='paused' ? 'active' : 'paused';
  try {
    await api('/subscriptions/'+encodeURIComponent(id),{method:'PUT',body:{status}});
    await refresh();
    toast(status==='paused' ? '已暂停追更' : '已恢复追更');
  } catch(e) { toast(e.message); }
  finally { button.disabled=false; }
}

const policyNames = {free_only:'仅免费',manual_confirm:'逐条确认',auto_unlock_with_budget:'预算内自动'};
let cd2Status = '';
function overview() {
  const meter=elById('re0Meter'), light=elById('cd2Light');
  light.className='capsule'+(cd2Status==='已连通'?' live':cd2Status==='检测失败'?' failed':'');
  light.textContent='CD2 · '+(state.configured ? cd2Status || '已配置' : '待配置');
  const expWarn = (state.re0_auth_mode === 'proxy' && typeof state.re0_proxy_days_left === 'number' && state.re0_proxy_days_left <= 3)
    ? ` · 授权剩 ${state.re0_proxy_days_left} 天` : '';
  meter.className = 'capsule' + (expWarn ? ' failed' : '');
  meter.textContent=`影巢 RE0 · ${policyNames[state.re0_unlock_mode] || '仅免费'} · 今日 ${state.re0_today_used || 0}/${state.re0_daily_points_budget ?? 50} 积分${expWarn}`;
  const enabledProviders = (state.enabled_providers || []).filter(k => k !== 're0');
  const sb = elById('sourceBadges');
  if (enabledProviders.length) {
    sb.innerHTML = enabledProviders.map(k =>
      `<button type="button" class="capsule" onclick="showView('sources')" title="已启用片源，点击管理数据源"><span class="source-dot"></span>${escHtml(providerLabels[k] || k)}</button>`
    ).join('');
  } else if ((state.enabled_providers || []).length === 0) {
    sb.innerHTML = `<button type="button" class="capsule failed" onclick="showView('sources')">未启用片源</button>`;
  } else {
    sb.innerHTML = '';
  }
  elById('subCount').textContent=state.subscriptions.length;
}

async function probeCd2() {
  if (!state.configured) return showView('cfg');
  const button=elById('cd2Light');
  button.disabled=true;
  button.textContent='CD2 · 检测中…';
  try {
    const r=await api('/settings/test-cd2',{method:'POST'});
    if (!r.is_login || !r.system_ready) throw new Error('请检查 CD2 登录和就绪状态');
    cd2Status='已连通';
    toast(`CD2 已连通 · 暂存目录${r.staging_exists ? '存在' : '将自动创建'}`);
  } catch(e) { cd2Status='检测失败'; toast(e.message); }
  finally {button.disabled=false; overview();}
}


let feedFilter = 'all';
function timelineHtml(items, filter='all') {
  const visible = items.filter(row => {
    if (filter === 'alerts') return ['warn','error'].includes(row.level);
    if (filter === 'inbox') return row.kind.startsWith('inbox_');
    if (filter === 'landed') return ['check','episode'].includes(row.kind) &&
      (row.details?.landed > 0 || row.details?.upgraded > 0);
    return true;
  });
  if (!visible.length) return filter === 'all' ? '暂无追更动态，检查订阅或投递后将在这里显示。' : '近期暂无此类动态';
  const names = new Map((state.subscriptions || []).map(s => [s.id,s.title]));
  return visible.map(row => {
    const label = [names.get(row.sub_id),row.title].filter(Boolean).join(' · ');
    return `<div class="event ${escHtml(row.level)}"><time>${escHtml(fmtTime(row.ts))}</time>
      <div><strong>${escHtml(label)}</strong>${escHtml(row.summary)}</div></div>`;
  }).join('');
}

function renderActivity() {
  const stats = state.activity_stats || {};
  const sumHint = elById('activitySummaryHint');
  if (sumHint) {
    sumHint.textContent = `近 24 小时 · 入库 ${Number(stats.landed || 0)} · 洗版 ${Number(stats.upgraded || 0)} · 告警 ${Number(stats.warnings || 0)}`;
  }
  elById('activityStats').innerHTML = '<span>近 24 小时</span>' +
    Object.entries({landed:'新增入库',upgraded:'洗版',warnings:'告警',skipped:'跳过'}).map(([k,label]) =>
      `<span class="${k==='warnings'?'alerts':''}">${label}<b>${Number(stats[k] || 0)}</b></span>`).join('');
  for (const btn of elById('activityFilters').children) {
    btn.setAttribute('aria-pressed',String(btn.dataset.feed === feedFilter));
    btn.onclick = () => { feedFilter=btn.dataset.feed; renderActivity(); };
  }
  const list = elById('activityList');
  list.innerHTML = timelineHtml(state.recent_activity || [],feedFilter);
  list.scrollTop = 0;
}

async function loadSubActivity(id, panel) {
  try {
    const data = await api('/activity?sub_id='+encodeURIComponent(id)+'&limit=10');
    if (panel.isConnected && activeSubId === id) panel.innerHTML = timelineHtml(data.items || []);
  } catch { panel.textContent='暂时无法读取作品动态，请刷新重试。'; }
}

async function refresh() {
  state = await api("/state");
  if (typeof refreshP115LibraryPickers === "function") refreshP115LibraryPickers();
  overview();
  document.getElementById("cfgBanner").style.display = state.configured ? "none" : "flex";
  const subs = state.subscriptions || [];
  const inbox = state.pending_inbox || [];
  const tvActive = subs.filter(s => s.kind === "tv" && s.status !== "completed");
  const mvActive = subs.filter(s => s.kind === "movie" && s.status !== "completed");
  const doneList = subs.filter(s => s.status === "completed");
  const lp = state.last_poll;
  const bridgeTotal = mcBridgeData?.summary?.total;
  const bridgePart = typeof bridgeTotal === "number" ? ` · 智能分流 ${bridgeTotal} 部` : "";
  if (!subs.length && Date.now()-readings.sync.at>5000) refreshP115Sync();
  document.getElementById("pollInfo").textContent =
    `独立追更 ${subs.length} 部（剧集 ${tvActive.length} · 电影 ${mvActive.length} · 已完成 ${doneList.length}` +
    (inbox.length ? ` · 待确认 ${inbox.length}` : "") +
    `）${bridgePart}` + (lp ? ` · 上次轮询 ${fmtTime(lp.at)}` : ` · 每 ${state.poll_interval_minutes || 30} 分钟自动轮询`);

  document.getElementById("libSelect").innerHTML = '<option value="">自动匹配媒体库（推荐）</option>' +
    (state.libraries || []).map(l => `<option value="${escHtml(l.id)}">${escHtml(l.name)} (${escHtml(l.kind)})</option>`).join("");

  renderInbox();
  renderActivity();
  renderWall();
}

const pickedSubs = new Set();
let subFilter = 'all', batchBusy = false;
function matchesSubscription(s, keyword, status) {
  const text = [s.title,s.year,...(s.keywords || [])].join(' ').toLowerCase();
  if (!text.includes(keyword.trim().toLowerCase())) return false;
  if (status === 'missing') return s.kind === 'tv' && s.episode_summary?.missing_count > 0;
  if (status === 'error') return Boolean(s.diagnostic || s.last_error);
  return status === 'all' || s.status === status;
}
function filterWall(status=subFilter) {
  subFilter=status;
  pickedSubs.clear();
  elById('batchFeedback').textContent='';
  renderWall(false);
}
function pickSubscription(box) {
  if (box.checked && pickedSubs.size >= 30) {box.checked=false;return toast('单次最多选择 30 部');}
  if (box.checked) pickedSubs.add(box.dataset.pick);
  else pickedSubs.delete(box.dataset.pick);
  syncPicks();
}
function selectVisible(checked) {
  pickedSubs.clear();
  const boxes = [...document.querySelectorAll('#wallRoot [data-pick]')];
  if (checked) {
    boxes.slice(0,30).forEach(b=>pickedSubs.add(b.dataset.pick));
    if (boxes.length>30) toast('单次上限 30 部，已选择前 30 部');
  }
  syncPicks();
}
function syncPicks() {
  const boxes = [...document.querySelectorAll('#wallRoot [data-pick]')];
  const n=pickedSubs.size, all=elById('selectVisible');
  boxes.forEach(box=>{box.checked=pickedSubs.has(box.dataset.pick);box.disabled=batchBusy;});
  elById('batchBar').hidden=!n;
  elById('pickAllLabel').hidden=!boxes.length;
  all.disabled=batchBusy || !boxes.length;
  all.indeterminate=n>0 && n<boxes.length;
  all.checked=n>0 && n===boxes.length;
  elById('pickedCount').textContent=batchBusy?'正在处理…':'已选 '+n+' / '+boxes.length+' 部';
  document.querySelectorAll('#batchBar button').forEach(b=>b.disabled=batchBusy || !n);
}
async function runBatch(action) {
  if (batchBusy || !pickedSubs.size) return;
  const ids=[...pickedSubs], feedback=elById('batchFeedback');
  if (action==='check' && !await uiConfirm('将依次检查 '+ids.length+' 部订阅，可能转存文件并按现有策略使用积分。继续吗？', { title: '批量检查确认' })) return;
  batchBusy=true;syncPicks();feedback.textContent='';
  try {
    const {results}=await api('/subscriptions/batch',{body:{ids,action}});
    const failures=results.filter(row=>!row.ok);
    const names=new Map(state.subscriptions.map(s=>[s.id,s.title]));
    const lines=failures.map(r=>(names.get(r.sub_id)||r.sub_id)+' · '+(r.diagnostic?.reason||'操作失败')+' · '+(r.diagnostic?.suggestion||'请重试'));
    const done=action==='check'?0:results.filter(r=>r.status==='completed').length;
    lines.unshift('成功 '+(results.length-failures.length-done)+' 部 · 失败 '+failures.length+' 部'+(done?' · 已完成跳过 '+done+' 部':''));
    feedback.textContent=lines.join('\n');
    pickedSubs.clear();
    await refresh();
  } catch(e) {feedback.textContent='批量处理失败 · '+e.message;}
  finally {batchBusy=false;syncPicks();}
}
function renderWall(refreshDetail=true) {
  const root = elById('wallRoot');
  const empty = !state.subscriptions.length;
  elById('startHere').hidden = !empty;
  elById('wallFilters').hidden = elById('pollAll').hidden = empty;
  const subs=state.subscriptions.filter(s=>matchesSubscription(s,elById('subSearch').value,subFilter));
  const libMap=Object.fromEntries((state.libraries||[]).map(l=>[l.id,l.name]));
  const tvActive=subs.filter(s=>s.kind==='tv' && s.status!=='completed');
  const mvActive=subs.filter(s=>s.kind==='movie' && s.status!=='completed');
  const doneList=subs.filter(s=>s.status==='completed');
  for (const id of pickedSubs) if (!subs.some(s=>s.id===id)) pickedSubs.delete(id);
  document.querySelectorAll('#subFilters button').forEach(b=>{
    b.setAttribute('aria-pressed',String(b.dataset.status===subFilter));
    b.onclick=()=>filterWall(b.dataset.status);
  });
  if (!subs.length) {
    closeSubDetail();
    if (state.subscriptions.length) {
      root.innerHTML=`<div class="empty">
        <div class="empty-illu" aria-hidden="true"><svg width="28" height="28" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg></div>
        <div class="empty-title">没有符合条件的订阅</div>
        <div class="empty-desc">尝试调整搜索关键词或切换上方状态筛选胶囊。</div>
        <button class="btn" onclick="elById('subSearch').value='';filterWall('all')">重置筛选</button>
      </div>`;
      syncPicks();return;
    }
    root.replaceChildren();
    syncPicks();return;
  }

  const sections = [
    { name: "剧集追更", items: tvActive },
    { name: "电影订阅", items: mvActive },
    { name: "已收齐 / 已入库", items: doneList },
  ].filter(sec => sec.items.length > 0);

  root.innerHTML = sections.map(sec => `
    <section class="wall-sec">
      <h3><span class="sec-title">${sec.name}</span><span class="sec-count tnum">${sec.items.length}</span></h3>
      <div class="wall-grid">${sec.items.map(s => renderSubCard(s, libMap)).join("")}</div>
    </section>`).join("");

  syncPicks();
  if (activeSubId) {
    if (!subs.some(s => s.id === activeSubId)) closeSubDetail();
    else if (refreshDetail) renderSubDetail();
  }
}

function openSubDetail(id) {
  if (activeSubId === id) {
    closeSubDetail();
    return;
  }
  activeSubId = id;
  renderSubDetail();
  document.querySelectorAll("#wallRoot .poster-card").forEach(el => {
    el.classList.toggle("selected", el.dataset.subId === String(id));
  });
  const panel = document.getElementById("subDetailPanel");
  panel.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function closeSubDetail() {
  activeSubId = null;
  const panel = document.getElementById("subDetailPanel");
  panel.classList.remove("show");
  panel.innerHTML = "";
  document.querySelectorAll("#wallRoot .poster-card.selected").forEach(el => el.classList.remove("selected"));
}

function toggleSubDetailMode() {
  const mode = document.getElementById("sdMode").value;
  document.getElementById("sdKwWrap").style.display = mode === "search" ? "flex" : "none";
  document.getElementById("sdChWrap").style.display = mode === "search" ? "flex" : "none";
  document.getElementById("sdIncWrap").style.display = mode === "search" ? "flex" : "none";
  document.getElementById("sdExcWrap").style.display = mode === "search" ? "flex" : "none";
  document.getElementById("sdUrlWrap").style.display = mode === "search" ? "none" : "flex";
  document.getElementById("sdPwdWrap").style.display = mode === "search" ? "none" : "flex";
}

function formatDiagStats(stats) {
  if (!stats || typeof stats !== "object") return "";
  const labels = {
    candidates_seen: "检查候选",
    year_mismatch: "年份不符跳过",
    live_action_excluded: "排除真人剧",
    anime_excluded: "排除动漫版",
    other_season: "跨季隔离跳过",
    snap_rejected: "分享内容防串片拦截",
    ambiguous_homonym: "同名模糊跳过",
    exclude_keyword: "排除词跳过",
    include_keyword_missed: "缺少包含词跳过",
    already_landed: "已存在跳过",
    special_filtered: "特别篇过滤",
    ad_or_small: "广告/小文件过滤",
    unparsed_episode: "未识别集号跳过",
    quota_skipped: "单轮配额延后",
    upgraded: "洗版升级",
  };
  const chips = Object.entries(stats)
    .filter(([k, v]) => Number(v) > 0 && labels[k])
    .map(([k, v]) => `<span class="diag-chip">${escHtml(labels[k])}: ${Number(v)}</span>`);
  return chips.length ? `<div class="diag-strip">${chips.join("")}</div>` : "";
}

const episodeStates={landed:'已入库',missing:'缺失',pending_inbox:'待确认',upgradable:'可洗版',excluded:'非目标'};
function episodeLabel(row) {
  const tags = [...new Set([row.resolution,row.source,...(row.quality||[])].filter(Boolean))];
  if (row.size) tags.push((row.size/1073741824).toFixed(2)+' GB');
  return [row.code,episodeStates[row.status],...tags].join(' · ');
}
async function loadEpisodes(id,board) {
  try {
    const {summary,seasons}=await api('/subscriptions/'+encodeURIComponent(id)+'/episodes');
    if (!board.isConnected || id!==activeSubId) return;
    const cells=seasons.flatMap(season=>season.episodes);
    if (!cells.length) {board.textContent='暂无集数记录。填写本季总集数或指定集号后可查看缺集。';return;}
    board.innerHTML='<div class="ep-head"><strong>集数矩阵</strong><span>目标 '+Number(summary.total_expected)+
      ' 集 · 缺 '+Number(summary.missing_count)+' 集 · 待确认 '+Number(summary.pending_count)+' 集 · 可洗版 '+Number(summary.upgradable_count)+' 集</span></div>'+
      '<div class="ep-legend" aria-label="按集数状态筛选"><button data-ep-state="all">全部</button>'+
      Object.entries(episodeStates).map(([status,label])=>'<button data-ep-state="'+status+'"><i></i>'+label+'</button>').join('')+'</div>'+
      '<div id="episodeRows"></div><div class="ep-inspector" aria-live="polite"></div>';
    const rows=board.querySelector('#episodeRows'), inspector=board.querySelector('.ep-inspector');
    const filters=board.querySelectorAll('.ep-legend button');
    function selectEpisode(cell,row,season) {
      rows.querySelectorAll('[aria-pressed=true]').forEach(b=>b.setAttribute('aria-pressed','false'));
      cell.setAttribute('aria-pressed','true');
      const detail=document.createElement('span');detail.textContent=episodeLabel(row);
      inspector.replaceChildren(detail);
      if (!['missing','upgradable'].includes(row.status)) return;
      const body={season,target_episodes:[row.episode]};
      const preview=document.createElement('button'), check=document.createElement('button');
      preview.className='btn primary';preview.textContent='单集预演';preview.onclick=()=>simulate(id,body);
      check.className='btn';check.textContent='定向检查';
      check.onclick=async()=>{
        if (!await uiConfirm('仅检查 '+row.code+'，可能转存文件并按现有策略使用积分。继续吗？', { title: '单集定向检查' })) return;
        check.disabled=true;
        try {await checkOne(id,body);} finally {check.disabled=false;}
      };
      inspector.append(preview,check);
    }
    function renderSeasonRows(status) {
      rows.replaceChildren();inspector.textContent='';
      filters.forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.epState===status)));
      for (const {season,episodes} of seasons) {
        const visible=episodes.filter(row=>status==='all'||row.status===status);
        if (!visible.length) continue;
        const group=document.createElement('section');group.className='ep-season';
        const heading=document.createElement('h5');heading.textContent='第 '+season+' 季';
        const grid=document.createElement('div');grid.className='ep-grid';
        for (const row of visible) {
          const cell=document.createElement('button');cell.className='ep-cell';cell.dataset.epState=row.status;
          cell.textContent='E'+String(row.episode).padStart(2,'0');cell.title=episodeLabel(row);
          cell.setAttribute('aria-label',cell.title);cell.setAttribute('aria-pressed','false');
          cell.onclick=()=>selectEpisode(cell,row,season);grid.append(cell);
        }
        group.append(heading,grid);rows.append(group);
      }
      if (!rows.children.length) rows.textContent='没有符合此状态的集数';
      else inspector.textContent='选择格子查看详情，缺失或可洗版集可单独预演与检查。';
    }
    filters.forEach(b=>b.onclick=()=>renderSeasonRows(b.dataset.epState));
    renderSeasonRows('all');
  } catch(e) {board.textContent='暂时无法读取集数记录，请稍后重试。';}
}

function renderSubDetail() {
  const panel = document.getElementById("subDetailPanel");
  const s = (state.subscriptions || []).find(x => x.id === activeSubId);
  if (!s) { closeSubDetail(); return; }
  const isTv = s.kind === "tv";
  const eps = sortEpTags(s.landed_episodes || []);
  const files = s.landed_files || [];
  const triedCount = Object.keys(s.share_progress || {}).length + (s.tried_urls || []).length;
  const statusMap = { active: "追更中", paused: "已暂停", completed: isTv ? "已收齐" : "已入库" };
  const epsText = isTv
    ? (eps.length ? `${eps.length}${s.total_episodes ? "/" + s.total_episodes : ""} 集（${eps.map(formatEpTag).join(", ")}）` : `0${s.total_episodes ? "/" + s.total_episodes : ""} 集`)
    : (files.length ? `已入库 ${files.length} 个文件` : "尚未入库");

  const libs = state.libraries || [];
  const isAutoLib = s.auto_library !== false;
  const curLibObj = libs.find(l => String(l.id) === String(s.library_id || ""));
  const autoLabel = curLibObj ? `自动匹配媒体库（当前：${curLibObj.name}）` : "自动匹配媒体库";
  const libOpts = `<option value=""${isAutoLib ? " selected" : ""}>${escHtml(autoLabel)}</option>` +
    (isAutoLib ? '' : missingLibraryOption(s.library_id)) + libs.map(l =>
    `<option value="${escHtml(l.id)}"${!isAutoLib && String(s.library_id || "") === String(l.id) ? " selected" : ""}>${escHtml(l.name)} (${escHtml(l.kind)})</option>`
  ).join("");

  const allCh = Array.from(new Set([...(state.tg_channels || []), ...(s.channels || [])]));
  const selCh = new Set(s.channels || []);
  const chChips = allCh.length
    ? allCh.map(c => `<button type="button" class="sub-ch-chip${selCh.has(c) ? " active" : ""}" data-ch="${escHtml(c)}" title="@${escHtml(c)}" onclick="this.classList.toggle('active')">${escHtml(tgChannelLabel(c))}</button>`).join("")
    : '<span style="font-size:12px;color:var(--text-faint)">未配置 TG 频道</span>';

  const showSearch = s.mode === "search";
  const showLink = !showSearch;
  const heroPosterUrl = safePoster(s.poster_url);
  const heroHue = posterHue(s.title);
  const isPaused = s.status === "paused";
  const isDone = s.status === "completed";
  const heroChipCls = s.last_error ? "err" : isDone ? "done" : isPaused ? "paused" : "";

  panel.innerHTML = `
    <div class="hero-banner">
      <div class="hero-backdrop" style="--hue:${heroHue}">
        <div class="hero-bg-fallback"></div>
        ${heroPosterUrl ? `<img class="hero-bg-img" src="${escHtml(heroPosterUrl)}" referrerpolicy="no-referrer" alt="" onerror="this.remove()">` : ""}
        <div class="hero-scrim"></div>
      </div>
      <div class="hero-inner">
        <div class="sub-detail-poster">
          ${posterImage(s.poster_url, s.title)}
        </div>
        <div class="hero-top-info">
          <div class="sub-detail-head">
            <h4 class="sub-detail-title">
              <span>${escHtml(s.title)}</span>
              ${s.year ? `<span class="badge badge-gold tnum">${escHtml(s.year)}</span>` : ""}
              ${isTv ? `<span class="badge badge-anime tnum">第 ${Number(s.season) || 1} 季</span>` : '<span class="badge badge-anime">电影</span>'}
              ${s.is_anime ? '<span class="badge badge-anime">动漫</span>' : ""}
              ${s.has_homonym_conflict ? '<span class="badge badge-warn">同名防串片</span>' : ""}
              <span class="chip ${heroChipCls}"><span class="dot"></span>${escHtml(statusMap[s.status] || s.status)}</span>
            </h4>
            <button class="btn" onclick="closeSubDetail()">收起</button>
          </div>
          <div class="hero-meta-row tnum">
            <span>类型：${isTv ? (s.is_anime ? "动漫剧集" : "剧集") : (s.is_anime ? "动画电影" : "电影")}${s.tmdb_id ? " · TMDB " + escHtml(s.tmdb_id) : ""}</span>
            <span>进度：${escHtml(epsText)}</span>
            <span>上次检查：${fmtTime(s.last_checked_at)}</span>
            ${s.last_landed_at ? `<span>最近入库：${fmtTime(s.last_landed_at)}</span>` : ""}
            <span>已尝试链接：${triedCount}</span>
          </div>
        </div>
        <div class="hero-lower">
          <div id="sdRoutePreview" class="route-preview"></div>
          ${s.diagnostic
            ? '<div class="sub-detail-err"><b>' + escHtml(s.diagnostic.label) + '</b> · ' + escHtml(s.diagnostic.reason) + '<br>建议操作 · ' + escHtml(s.diagnostic.suggestion) + '</div>'
            : '<div class="hero-meta-row"><span class="hero-health-ok">● 运行健康 · 无异常告警</span></div>'}
          ${formatDiagStats(s.last_stats)}
          <div class="hero-actions">
            <button class="btn primary" onclick="simulate(${jsArg(s.id)})">干跑预演</button>
            <button class="btn ghost" onclick="checkOne(${jsArg(s.id)})">立即检查</button>
            ${isDone ? "" : `<button class="btn" onclick="togglePause(${jsArg(s.id)}, this)">${isPaused ? "恢复追更" : "暂停追更"}</button>`}
          </div>
        </div>
      </div>
    </div>
    <div class="sub-detail-body">
      <section class="activity"><h3>作品近期动态</h3><div id="subActivity" class="timeline">正在读取动态…</div></section>
      ${isTv ? '<section id="episodeBoard" class="episode-board" aria-label="集数矩阵">读取集数记录…</section>' : ''}

      <div class="sub-detail-form">
        <div class="sub-detail-field">
          <label for="sdMode">追更模式</label>
          <select id="sdMode" onchange="toggleSubDetailMode()">
            <option value="search"${s.mode === "search" ? " selected" : ""}>多源自动追更</option>
            <option value="share_watch"${s.mode === "share_watch" ? " selected" : ""}>固定分享链接追更</option>
            <option value="oneshot"${s.mode === "oneshot" ? " selected" : ""}>单次转存</option>
          </select>
        </div>
        <div class="sub-detail-field">
          <label for="sdStatus">订阅状态</label>
          <select id="sdStatus">
            <option value="active"${s.status === "active" ? " selected" : ""}>追更中</option>
            <option value="paused"${s.status === "paused" ? " selected" : ""}>已暂停</option>
            <option value="completed"${s.status === "completed" ? " selected" : ""}>已完成</option>
          </select>
        </div>
        <div class="sub-detail-field">
          <label for="sdLib">目标媒体库（切回自动重算）</label>
          <select id="sdLib" onchange="refreshDetailRoutePreview(${jsArg(s.id)})">${libOpts}</select>
        </div>
        ${isTv ? `
        <div class="sub-detail-field">
          <label for="sdSeason">季号（Season）</label>
          <input id="sdSeason" type="number" min="1" max="99" value="${escHtml(s.season || 1)}" onchange="refreshDetailRoutePreview(${jsArg(s.id)})">
        </div>
        <div class="sub-detail-field">
          <label for="sdEpisodes">仅追本季指定集（留空补全）</label>
          <input id="sdEpisodes" placeholder="如 2,5" value="${escHtml((s.target_episodes||[]).join(','))}">
          <label for="sdTotalEps">总集数（留空不限）</label>
          <input id="sdTotalEps" type="number" min="1" placeholder="如 12" value="${escHtml(s.total_episodes || "")}">
        </div>` : ""}
        <div class="sub-detail-field full" id="sdKwWrap" style="display:${showSearch ? "flex" : "none"}">
          <label for="sdKeywords">搜索关键词（逗号分隔，供文本来源匹配）</label>
          <input id="sdKeywords" type="text" value="${escHtml((s.keywords || []).join(", "))}" placeholder="${escHtml(s.title)}">
        </div>
        <div class="sub-detail-field" id="sdIncWrap" style="display:${showSearch ? "flex" : "none"}">
          <label for="sdIncludeKw">包含关键词（命中任意一个才收）</label>
          <input id="sdIncludeKw" type="text" value="${escHtml((s.include_keywords || []).join(", "))}" placeholder="如：动画, 4K, 简繁">
        </div>
        <div class="sub-detail-field" id="sdExcWrap" style="display:${showSearch ? "flex" : "none"}">
          <label for="sdExcludeKw">排除关键词（可选，命中则拒收）</label>
          <input id="sdExcludeKw" type="text" value="${escHtml((s.exclude_keywords || []).join(", "))}" placeholder="如：真人版, 枪版, 生肉">
        </div>
        <div class="sub-detail-field full" id="sdChWrap" style="display:${showSearch ? "flex" : "none"}">
          ${sourceChoices('sdProviders',s.providers)}
          <p class="hint">${escHtml(Object.entries(s.provider_counts||{}).map(([k,v])=>(providerLabels[k]||k)+' '+v+' '+(s.provider_errors?.[k]||'')).join(' / '))}</p>
          <label>限定 TG 频道（不选则搜索全部已配置频道）</label>
          <div class="sub-detail-chips" id="sdChannels">${chChips}</div>
        </div>
        <div class="sub-detail-field full" id="sdUrlWrap" style="display:${showLink ? "flex" : "none"}">
          <label for="sdShareUrl">115 分享链接 / 磁力 / ed2k</label>
          <input id="sdShareUrl" type="text" value="${escHtml(s.share_url || "")}" placeholder="https://115cdn.com/s/...">
        </div>
        <div class="sub-detail-field" id="sdPwdWrap" style="display:${showLink ? "flex" : "none"}">
          <label for="sdSharePwd">提取码（可选）</label>
          <input id="sdSharePwd" type="password" autocomplete="new-password" value="${escHtml(s.share_password || "")}" placeholder="4位访问码">
        </div>
        <div class="sub-detail-field full">
          <div class="toggle-row">
            <label class="toggle-item"><input type="checkbox" id="sdIsAnime"${s.is_anime ? " checked" : ""}><span>标记为动漫（启用动漫↔真人防串片互斥）</span></label>
            ${isTv ? `<label class="toggle-item"><input type="checkbox" id="sdAllowMultiSeason"${s.allow_multi_season ? " checked" : ""}><span>允许接收多季（自动分入 Season 01/02...）</span></label>` : ""}
            <label class="toggle-item"><input type="checkbox" id="sdBestVersion"${s.best_version ? " checked" : ""}><span>开启洗版（更高画质/大体积先搬新再删旧）</span></label>
            ${isTv ? `<label class="toggle-item"><input type="checkbox" id="sdFilterSpecials"${s.filter_specials !== false ? " checked" : ""}><span>过滤 S00 / OVA / SP 特别篇</span></label>` : ""}
          </div>
        </div>
      </div>

      <div class="sub-detail-actions">
        <button class="btn primary" id="sdSaveBtn" onclick="saveSubDetail(${jsArg(s.id)})">保存修改</button>
        <button class="btn" onclick="checkOne(${jsArg(s.id)})">立即检查</button>
        <button class="btn danger" onclick="delSub(${jsArg(s.id)})">删除订阅</button>
      </div>
    </div>`;
  panel.classList.add("show");
  loadSubActivity(s.id,elById("subActivity"));
  if (isTv) loadEpisodes(s.id,elById("episodeBoard"));
  refreshDetailRoutePreview(s.id);
}

async function saveSubDetail(id) {
  const s = (state.subscriptions || []).find(x => x.id === id);
  if (!s) return;
  const btn = document.getElementById("sdSaveBtn");
  const mode = document.getElementById("sdMode").value;
  const status = document.getElementById("sdStatus").value;
  const libVal = document.getElementById("sdLib").value;
  const payload = {
    mode,
    status,
    library_id: libVal ? Number(libVal) : null,
    is_anime: Boolean(document.getElementById("sdIsAnime").checked),
    best_version: Boolean(document.getElementById("sdBestVersion").checked),
    clear_error: true,
  };
  if (s.kind === "tv") {
    const sea = Number(document.getElementById("sdSeason").value || 1);
    const totRaw = document.getElementById("sdTotalEps").value.trim();
    payload.season = Math.max(1, Math.min(99, sea));
    try { payload.target_episodes=episodeList('sdEpisodes'); } catch(e) { return toast(e.message); }
    payload.total_episodes = totRaw ? Number(totRaw) : null;
    payload.allow_multi_season = Boolean(document.getElementById("sdAllowMultiSeason").checked);
    payload.filter_specials = Boolean(document.getElementById("sdFilterSpecials").checked);
  }
  if (mode === "search") {
    const kwRaw = document.getElementById("sdKeywords").value;
    const incRaw = document.getElementById("sdIncludeKw").value;
    const excRaw = document.getElementById("sdExcludeKw").value;
    payload.keywords = kwRaw.split(/[,，]/).map(x => x.trim()).filter(Boolean);
    payload.include_keywords = incRaw.split(/[,，]/).map(x => x.trim()).filter(Boolean);
    payload.exclude_keywords = excRaw.split(/[,，]/).map(x => x.trim()).filter(Boolean);
    payload.providers = readChoices("sdProviders");
    payload.channels = Array.from(document.querySelectorAll("#sdChannels .sub-ch-chip.active"))
      .map(el => el.getAttribute("data-ch"))
      .filter(Boolean);
  } else {
    payload.share_url = document.getElementById("sdShareUrl").value.trim();
    const password = document.getElementById("sdSharePwd").value.trim();
    if (password!=="***") payload.share_password=password;
    else if (payload.share_url!==s.share_url) payload.share_password='';
  }

  btn.disabled = true;
  btn.textContent = "保存中...";
  try {
    await api(`/subscriptions/${encodeURIComponent(id)}`, { method: "PUT", body: payload });
    toast("已保存追更设置");
    await refresh();
  } catch (e) {
    toast("保存失败：" + e.message);
  } finally {
    if (document.getElementById("sdSaveBtn")) {
      document.getElementById("sdSaveBtn").disabled = false;
      document.getElementById("sdSaveBtn").textContent = "保存修改";
    }
  }
}

let searchResItems = [];
let searchResQuery = "";
let searchResFilter = "all";

function renderResSearchBox(data, loading = false) {
  const box = document.getElementById("resSearchBox");
  if (!box) return;
  if (loading) {
    box.classList.add("show");
    box.innerHTML = `<div class="res-search-head"><strong style="font-size:13.5px">片源搜索结果（多源）</strong><span style="font-size:12px;color:var(--text-muted)">正在检索「${escHtml(searchResQuery)}」...</span></div><div class="res-search-list" aria-label="正在加载片源"><div class="skeleton-row"></div><div class="skeleton-row"></div><div class="skeleton-row"></div></div>`;
    return;
  }
  const items = (data && data.items) || [];
  const counts = data?.counts || {total:items.length};
  const visible = searchResFilter === "all" ? items : items.filter(it => it.sources.includes(searchResFilter));
  const errNote = Object.entries(data.errors || {}).map(([k,v]) => (providerLabels[k] || k)+' · '+v).join(' / ');
  const autoHint = (!picked && autoTmdbTarget && (autoTmdbTarget.title || autoTmdbTarget.name))
    ? `已自动按 TMDB《${autoTmdbTarget.title || autoTmdbTarget.name}》检索影巢（点下方海报可切换作品）` : "";
  box.classList.add("show");
  box.innerHTML = `
    <div class="res-search-head">
      <div class="res-search-tabs">
        <strong style="font-size:13.5px;margin-right:4px">片源结果</strong>
        <button type="button" class="pill ${searchResFilter === "all" ? "active" : ""}" style="padding:3px 10px;font-size:12px" onclick="setResFilter('all')">全部 (${Number(counts.total)})</button>
        ${Object.keys(providerLabels).filter(k=>k in counts).map(k=>`<button type="button" class="pill ${searchResFilter===k?'active':''}" onclick="setResFilter('${k}')">${providerLabels[k]} (${Number(counts[k])})</button>`).join('')}
      </div>
      <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
        ${autoHint ? `<span style="font-size:11.5px;color:var(--ok)">${escHtml(autoHint)}</span>` : ""}
        ${errNote ? `<span style="font-size:11.5px;color:var(--err)">${escHtml(errNote)}</span>` : ""}
        <button type="button" class="btn" style="padding:4px 10px;font-size:12px" onclick="runResourceSearch(true)">搜 TG 全历史</button>
      </div>
    </div>
    ${visible.length ? `<div class="res-search-list">${visible.map((it) => {
      const idx = items.indexOf(it);
      const srcLabel = it.sources.map(k=>providerLabels[k]||k).join(' + ') + (it.channel ? ' · '+tgChannelLabel(it.channel):'');
      const cost = {free:'免费',unlocked:'已解锁',locked:'需 '+it.points+' 积分',pending:'待核对',unknown:'费用未知'}[it.fee];
      const deferred = !it.url && it.source==='re0' && it.slug && ['free','unlocked'].includes(it.fee);
      const specsHtml = (it.specs || []).map(sp => `<span class="badge badge-ok" style="font-size:10px;padding:1px 6px">${escHtml(sp)}</span>`).join("");
      return `<div class="res-row">
        <span class="res-src-badge ${it.source === "tg" ? "tg" : ""}">${escHtml(srcLabel)}</span>
        <span class="tg-badge">${escHtml((it.link_type || "115").toUpperCase())}</span>
        ${specsHtml}
        <span class="res-row-title" title="${escHtml(it.title || it.url)}">${escHtml(it.title || it.url)}</span>
        <span class="tg-badge">${escHtml(cost)}${deferred ? " · 待取链" : ""}</span>
        ${it.url ? `<button class="btn" onclick="copySearchRes(${idx})">复制</button><button class="btn primary" onclick="pickSearchResToLink(${idx})">转存此链</button>` :
          deferred ? `<button class="btn" onclick="resolveResource(${idx},this)">取链</button>` :
          it.fee==='pending' ? `<button class="btn" onclick="clearPendingResource(${idx},this)">核对后解除</button>` :
          it.fee==='locked' && ['manual_confirm','auto_unlock_with_budget'].includes(data.re0_unlock_mode) ? `<button class="btn" onclick="unlockResource(${idx},this)">解锁</button>` : ''}
      </div>`;
    }).join("")}</div>` : `<div style="font-size:12.5px;color:var(--text-faint);padding:8px 2px">暂未命中片源，你仍可在下方点选 TMDB 海报直接建立按片名自动追更。</div>`}`;
}

let lastResSearchData = null;
function setResFilter(f) {
  searchResFilter = f;
  if (lastResSearchData) renderResSearchBox(lastResSearchData, false);
}

async function copySearchRes(idx) {
  const it = searchResItems[idx];
  if (!it || !it.url) return;
  const txt = it.password && !it.url.includes("password=") ? `${it.url} 提取码: ${it.password}` : it.url;
  try { await navigator.clipboard.writeText(txt); toast("已复制链接"); } catch (_) { toast(txt); }
}

let _deliveringSearchLink = false;
async function pickSearchResToLink(idx) {
  const it = searchResItems[idx];
  if (!it?.url || !["free","unlocked"].includes(it.fee)) return;
  if (picked) {
    if (_deliveringSearchLink) return;
    const title = picked.title || picked.name || document.getElementById("qInput")?.value?.trim() || "";
    const isMovie = picked.media_type === "movie";
    const routeEl = document.getElementById("dockRoutePreview");
    const routeHint = routeEl && routeEl.style.display !== "none" ? String(routeEl.textContent || "").trim().replace(/\s+/g, " ") : "";
    const libSel = document.getElementById("libSelect");
    const libText = libSel && libSel.options && libSel.selectedIndex >= 0 ? libSel.options[libSel.selectedIndex].text : "自动匹配媒体库";
    const summary = [
      `作品：《${title}》${isMovie ? "（电影 · 单次转存入库）" : "（剧集 · 单次转存入库）"}`,
      `片源：${it.title || it.url}`,
      routeHint ? `匹配：${routeHint}` : `目标库：${libText}`,
    ].join("\n");
    if (!await uiConfirm(summary, { title: "确认一键转存入库", okText: "立即转存" })) return;
    _deliveringSearchLink = true;
    try {
      const libVal = libSel ? libSel.value : "";
      const totalVal = document.getElementById("totalEps")?.value || "";
      const body = {
        target_episodes: isMovie ? null : episodeList("targetEpisodes"),
        title,
        kind: isMovie ? "movie" : "tv",
        year: (picked.year || picked.release_year) ? Number(picked.year || picked.release_year) : null,
        tmdb_id: (picked.tmdb_id || picked.external_id || picked.id) ? Number(picked.tmdb_id || picked.external_id || picked.id) : null,
        poster_url: picked.poster_url || "",
        library_id: libVal ? Number(libVal) : null,
        season: Number(document.getElementById("seasonNum")?.value || 1),
        total_episodes: totalVal ? Number(totalVal) : null,
        mode: "oneshot",
        share_url: it.url || "",
        share_password: it.password || "",
        channels: [],
        providers: readChoices("dockProviders"),
        is_anime: Boolean(picked.is_anime),
        has_homonym_conflict: Boolean(picked.has_homonym_conflict),
        allow_multi_season: isMovie ? false : Boolean(document.getElementById("dockMultiSeason")?.checked),
        best_version: Boolean(document.getElementById("dockBestVersion")?.checked),
      };
      const sub = await api("/subscriptions", { body });
      clearPick();
      showView("subs");
      toast(`已提交《${title}》转存，正在自动匹配入库...`);
      await refresh();
      checkOne(sub.id);
    } catch (e) {
      toast("一键转存失败：" + e.message);
    } finally {
      _deliveringSearchLink = false;
    }
    return;
  }
  setAddMode("link");
  document.getElementById("shareUrl").value = it.url || "";
  document.getElementById("sharePwd").value = it.password || "";
  document.getElementById("linkMode").value = "oneshot";
  toast("已填入链接，点选下方海报即可转存入库");
}

let searchSequence = 0;
let autoTmdbTarget = null;
async function runResourceSearch(forceLive = false, autoTarget = null) {
  const sequence = ++searchSequence;
  const q = document.getElementById("qInput").value.trim();
  if (!q) return;
  searchResQuery = q;
  if (autoTarget !== undefined && autoTarget !== null) autoTmdbTarget = autoTarget;
  const target = picked || autoTmdbTarget;
  renderResSearchBox(null, true);
  try {
    const params = new URLSearchParams({q,limit:80,live:forceLive?'1':'0'});
    const rawTid = target?.tmdb_id ?? target?.external_id ?? target?.id;
    const tid = (rawTid !== undefined && rawTid !== null && /^\d+$/.test(String(rawTid).trim())) ? String(rawTid).trim() : "";
    if (tid) {
      params.set('tmdb_id', tid);
      params.set('kind', target.media_type || target.kind || 'movie');
      if ((target.media_type || target.kind) === 'tv') params.set('season', elById('seasonNum').value || 1);
    }
    const res = await api('/search-resources?'+params);
    if (sequence !== searchSequence) return;
    searchResItems = res.items || [];
    lastResSearchData = res;
    renderResSearchBox(res, false);
  } catch (e) {
    if (sequence !== searchSequence) return;
    searchResItems = [];
    lastResSearchData = {items:[],counts:{total:0},errors:{搜索:e.message}};
    renderResSearchBox(lastResSearchData, false);
  }
}

async function searchTmdb() {
  const q = document.getElementById("qInput").value.trim();
  if (!q) return toast("请输入片名");
  const kind = document.getElementById("kindFilter").value || null;
  const grid = document.getElementById("tmdbGrid");
  const secTitle = document.getElementById("tmdbSecTitle");
  if (secTitle) secTitle.style.display = "flex";
  grid.innerHTML = renderWallSkeleton(6);
  clearPick();
  autoTmdbTarget = null;
  searchResFilter = "all";
  const resPromise = runResourceSearch(false, null);
  try {
    const res = await api("/search-title", { body: { query: q, kind } });
    tmdbList = res.titles || [];
    if (!tmdbList.length) {
      grid.innerHTML = `<div class="empty" style="grid-column:1/-1">
        <div class="empty-illu" aria-hidden="true"><svg width="28" height="28" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg></div>
        <div class="empty-title">未找到相关 TMDB 影视作品</div>
        <div class="empty-desc">可以换一个常用译名重试，或直接切换「链接投递」粘贴分享链接。</div>
      </div>`;
      await resPromise;
      return;
    }
    grid.innerHTML = tmdbList.map((t, i) => {
      const title = t.title || t.name || "未命名";
      const isMovie = t.media_type === "movie";
      const typeLabel = t.is_anime ? (isMovie ? "动画电影" : "动漫") : (isMovie ? "电影" : "剧集");
      const rawScore = t.vote_average ?? t.rating;
      const score = rawScore != null && Number(rawScore) > 0 ? Number(rawScore).toFixed(1) : "";
      return `<div role="button" tabindex="0" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();this.click()}" class="poster-card tmdb-card" id="pk_${i}" onclick="pickTmdb(${i})">
        <div class="poster-frame">
          ${posterImage(t.poster_url,title)}
          <div class="chip-wrap">
            <span class="chip-group">
              <span class="chip"><span class="dot"></span>${escHtml(typeLabel)}</span>
              ${t.has_homonym_conflict ? '<span class="badge badge-warn">同名注意</span>' : ""}
            </span>
            ${score ? `<span class="chip rating tnum">★ ${escHtml(score)}</span>` : ""}
          </div>
        </div>
        <p class="card-title" title="${escHtml(title)}">${escHtml(title)}</p>
        <p class="card-meta tnum">${escHtml(t.year || t.release_year || "未知年份")} · ${escHtml(typeLabel)}${t.tmdb_id || t.external_id || t.id ? " · TMDB " + escHtml(t.tmdb_id || t.external_id || t.id) : ""}</p>
      </div>`;
    }).join("");
    await resPromise;
    // Auto-query RE0/Nullbr with the best matching TMDB title so users immediately see cloud hits.
    if (!picked && tmdbList.length > 0) {
      const exact = tmdbList.find(t => (t.title || t.name || "").trim().toLowerCase() === q.toLowerCase());
      const best = exact || tmdbList[0];
      const bestTid = best ? (best.tmdb_id ?? best.external_id ?? best.id) : null;
      if (best && bestTid !== null && /^\d+$/.test(String(bestTid).trim())) {
        await runResourceSearch(false, best);
      }
    }
  } catch (e) { grid.textContent="作品搜索失败，请稍后重试"; toast(e.message); }
}

let dockMatches = [];
let pickedMatchIdx = -1;
let selectedChannels = [];

async function pickTmdb(i) {
  document.getElementById("dockExtra").replaceChildren();
  picked = tmdbList[i];
  pickedMatchIdx = -1;
  selectedChannels = [...(state.tg_channels || [])];
  document.querySelectorAll("#tmdbGrid .poster-card").forEach((el, idx) => el.classList.toggle("selected", idx === i));
  const title = picked.title || picked.name || "";
  const isMovie = picked.media_type === "movie";
  const typeLabel = picked.is_anime ? (isMovie ? "动画电影" : "动漫") : (isMovie ? "电影" : "剧集");
  const img = document.getElementById("dockPoster");
  if (safePoster(picked.poster_url)) { img.src = safePoster(picked.poster_url); img.style.display = "block"; }
  else { img.style.display = "none"; }
  document.getElementById("dockTitle").textContent = `${title}${picked.year ? ` (${picked.year})` : ""} · ${typeLabel}`;
  document.getElementById("dockSub").textContent = `${picked.has_homonym_conflict ? "存在同名动漫/真人版本，已自动开启防串片保护 · " : ""}正在检索已启用的来源…`;
  document.getElementById("seasonNum").style.display = isMovie ? "none" : "inline-block";
  elById('targetEpisodes').hidden=isMovie;
  elById('targetEpisodes').value='';
  document.getElementById("totalEps").style.display = isMovie ? "none" : "inline-block";
  document.getElementById("dockMultiSeasonWrap").style.display = isMovie ? "none" : "inline-flex";
  document.getElementById("dockMultiSeason").checked = false;
  document.getElementById("dockBestVersion").checked = Boolean(state.default_best_version);
  const dockEl = document.getElementById("dock");
  dockEl.classList.add("show");
  dockEl.scrollIntoView({ behavior: "smooth", block: "nearest" });

  refreshDockRoutePreview();

  if (addMode === "link") {
    dockMatches = [];
    document.getElementById("dockSub").textContent = `${typeLabel} · 粘贴链接转存/追更`;
    document.getElementById("dockExtra").innerHTML = "";
    document.getElementById("dockSubmitBtn").textContent = "开始转存/追更";
    return;
  }

  dockMatches = [];
  renderDockExtra();
  await runResourceSearch(false);
  if (picked !== tmdbList[i]) return;
  dockMatches = searchResItems.filter(it=>it.url && ['free','unlocked'].includes(it.fee)).slice(0,12);
  renderDockExtra();
}

async function searchDockHistory() {
  await runResourceSearch(true);
  dockMatches = searchResItems.filter(it=>it.url && ['free','unlocked'].includes(it.fee)).slice(0,20);
  pickedMatchIdx = -1;
  renderDockExtra();
}

function renderDockExtra() {
  if (!picked) return;
  const isMovie = picked.media_type === "movie";
  const box = document.getElementById("dockExtra");
  const allCh = state.tg_channels || [];
  let html = sourceChoices("dockProviders",readChoices("dockProviders"));

  if (dockMatches.length > 0) {
    document.getElementById("dockSub").textContent = `多源命中 ${dockMatches.length} 条 · 可选择直链或自动追更`;
    html += `<div class="match-list">` +
      dockMatches.map((m, idx) => `
        <div class="match-opt ${pickedMatchIdx === idx ? "sel" : ""}" onclick="selectDockMatch(${idx})">
          <span class="tg-badge">${escHtml((m.link_type || "115").toUpperCase())}</span>
          ${m.from_live ? '<span class="tg-badge" style="background:rgba(16,185,129,.18);color:var(--ok)">历史</span>' : ''}
          <span style="flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${escHtml(m.title || m.url)}</span>
          <span style="color:var(--text-faint)" title="${escHtml(m.channel ? "@"+m.channel : providerLabels[m.source])}">${escHtml(m.channel ? tgChannelLabel(m.channel) : providerLabels[m.source])}</span>
        </div>`).join("") +
      `<div class="match-opt ${pickedMatchIdx === -1 ? "sel" : ""}" onclick="selectDockMatch(-1)">
        <span>按片名自动追更不同链接（多源）</span>
        <button type="button" class="btn" style="padding:3px 9px;font-size:11px;margin-left:auto" onclick="event.stopPropagation();searchDockHistory()">搜更多历史</button>
      </div></div>`;
  } else {
    document.getElementById("dockSub").textContent = "可按已选来源自动追更，积分资源请查看搜索结果";
  }

  if (pickedMatchIdx === -1) {
    if (allCh.length > 0) {
      html += `<div class="ch-chips"><span style="font-size:12px;color:var(--text-faint)">指定订阅频道：</span>` +
        allCh.map(ch => `<button type="button" class="ch-chip ${selectedChannels.includes(ch) ? "on" : ""}" title="@${escHtml(ch)}" onclick="toggleDockChannel(${jsArg(ch)})">${escHtml(tgChannelLabel(ch))}</button>`).join("") +
        `</div>`;
    } else {
      html += `<div style="font-size:12px;color:var(--text-faint)">未配置 TG 频道。</div>`;
    }
    document.getElementById("dockSubmitBtn").textContent = "加入自动追更";
  } else {
    document.getElementById("dockSubmitBtn").textContent = isMovie ? "转存所选资源" : "追更所选资源";
  }
  box.innerHTML = html;
}

function selectDockMatch(idx) {
  pickedMatchIdx = idx;
  renderDockExtra();
}

function toggleDockChannel(ch) {
  if (selectedChannels.includes(ch)) selectedChannels = selectedChannels.filter(c => c !== ch);
  else selectedChannels.push(ch);
  renderDockExtra();
}

function clearPick() {
  ++searchSequence;
  document.getElementById("dockExtra").replaceChildren();
  picked = null;
  syncPageAction();
  dockMatches = [];
  pickedMatchIdx = -1;
  document.querySelectorAll("#tmdbGrid .poster-card.selected").forEach(el => el.classList.remove("selected"));
  document.getElementById("dock").classList.remove("show");
  const rp = document.getElementById("dockRoutePreview");
  if (rp) rp.style.display = "none";
}

function episodeList(id) {
  const values=elById(id).value.trim().split(/[,，\s]+/).filter(Boolean);
  if (values.some(n=>!/^\d{1,4}$/.test(n)||Number(n)<1)) throw Error('请用逗号分隔有效集数');
  return [...new Set(values.map(Number))];
}

function circuitText(row) {
  if (!row.circuit_state) return '';
  const state = {closed:'正常',open:'已熔断',half_open:'半开待试探'}[row.circuit_state];
  return ' · 熔断状态 '+state+' · 连续失败 '+Number(row.consecutive_failures || 0)+' 次'+
    (row.cooldown_remaining_seconds ? ' · 剩余 '+Number(row.cooldown_remaining_seconds)+' 秒' : '');
}

async function resetCircuit(name, button) {
  button.disabled = true;
  try {
    await api('/health-matrix/reset?provider='+encodeURIComponent(name), {method:'POST'});
    button.parentElement.textContent = (providerLabels[name] || name)+' · 冷却已清除，等待下次搜索';
    elById('healthSummary').innerHTML = '';
    elById('healthButton').textContent = '重新体检';
    elById('healthButton').title = '';
  } catch(e) { toast(e.message); button.disabled=false; }
}

async function checkHealth() {
  const button=elById('healthButton'), again=elById('healthAgain');
  const hmPanel=elById('healthMatrixPanel');
  if (hmPanel) hmPanel.open = true;
  button.disabled=again.disabled=true;
  button.textContent='体检中…';
  try {
    const data=await api('/health-matrix');
    const names={cd2:'CD2',cookie_115:'115 会话',tg:'TG',pansou:'PanSou',re0:'RE0',nullbr:'Nullbr',mc_bridge:'MC 分流'};
    const rows=Object.entries(data);
    button.textContent='已连通 '+rows.filter(([,v])=>v.connected).length+' / '+rows.length;
    button.className='capsule'+(rows.some(([,v])=>v.connected===false)?' failed':'');
    elById('matrix').innerHTML=rows.map(([key,v])=>{
      const status=!v.configured?'未配置':v.connected?'已连通':'异常';
      const detail=(v.latency_ms==null?'':' · '+v.latency_ms+' ms')+(v.last_error?' · 最近错误 '+v.last_error:'');
      const reset = ['open','half_open'].includes(v.circuit_state) ?
        `<button class="btn" onclick="resetCircuit(${jsArg(key)},this)">恢复 ${escHtml(names[key]||key)}</button>` : '';
      return `<div class="circuit"><span class="capsule ${v.connected?'live':v.configured?'failed':''}">${escHtml((names[key]||key)+' · '+status+detail+circuitText(v))}</span>${reset}</div>`;
    }).join('');
    button.title=elById('matrix').innerText;
    elById('healthSummary').innerHTML=rows.map(([k,v])=>'<span class="capsule '+(v.connected?'live':v.configured?'failed':'')+'">'+escHtml(names[k]||k)+' · '+(v.circuit_state==='open'?'已熔断':v.circuit_state==='half_open'?'半开':v.connected?'正常':v.configured?'异常':'未配置')+'</span>').join('');
  } catch(e) {button.textContent='体检失败 · 重试';toast(e.message);}
  finally {button.disabled=again.disabled=false;}
}

let simulationId=0;
async function simulate(id,body) {
  const seq=++simulationId, drawer=elById('simulation'), output=elById('simResult');
  output.textContent='正在检查来源、分享目录和云端库存…';
  drawer.showModal();
  drawer.scrollTop=0;
  try {
    const result=await api(id?'/subscriptions/'+encodeURIComponent(id)+'/dry-run':'/dry-run-preview',{method:'POST',body});
    if (seq!==simulationId) return;
    const {counts,errors,route,plans,stats,quotes,warnings,conflicts=[]}=result;
    const labels={ad_or_small:'广告或样片',already_landed:'已有且无需洗版',special_filtered:'特别篇',
      other_season:'其他季',outside_target:'非目标集',unparsed_episode:'集数不明',quota_skipped:'超出配额',
      quality_or_title:'画质或片名不符',upgraded:'洗版',exclude_keyword:'排除词',include_keyword_missed:'未命中关键词',
      anime_excluded:'动画冲突',live_action_excluded:'真人冲突',year_mismatch:'年份不符',ambiguous_homonym:'同名歧义',manual:'手动分享'};
    const pairs=obj=>Object.entries(obj).map(([k,v])=>escHtml((labels[k]||providerLabels[k]||k)+' '+v)).join(' · ');
    const step=(title,html)=>'<section><h3>'+title+'</h3>'+html+'</section>';
    const mb=size=>size?Math.round(size/1048576)+' MB':'未知大小';
    output.innerHTML=step('01　来源与候选',(pairs(counts)||'无候选')+'<small>'+pairs(errors)+'</small>')+
      step('02　画质、字幕与选集','可检查 '+Number(result.matched)+' 个候选 · 计划 '+plans.length+' 项<small>'+pairs(stats)+'</small>')+
      step('03　入库位置',escHtml(route.library_name||'未确定媒体库')+'<small>'+escHtml(route.mc_entry_path)+'</small>'+escHtml(route.cd2_dest_dir||route.cd2_entry_path))+
      step('04　冲突与洗版',(plans.map(p=>'<div class="plan">'+escHtml(p.episode)+' · '+(p.action==='upgrade'?'洗版':'新增')+' · '+Number(p.subtitles)+' 条字幕<br>'+
        escHtml((p.previous_score!=null?mb(p.previous_size)+' / '+p.previous_score+' 分 → ':'')+mb(p.size)+' / '+p.score+' 分')+'<small>'+escHtml(p.path)+'</small></div>').join('')||'没有可确定的搬运计划')+
        conflicts.map(p=>'<small>'+escHtml(p.episode+' · 跳过 · 已有 '+mb(p.previous_size)+' / '+p.previous_score+' 分，候选 '+mb(p.size)+' / '+p.score+' 分')+'</small>').join(''))+
      step('05　积分估算',escHtml(policyNames[result.mode]||'仅免费')+' · 今日剩余 '+Number(result.remaining)+' 积分<br>预计本轮 '+Number(result.estimated_points||0)+' 积分 · 实际扣费 0<br>'+
        (quotes.map(q=>escHtml((q.source||'RE0')+' · '+(q.points==null?'报价未知':q.points+' 积分')+(q.gap_match?' · 匹配缺集':' · 未确认缺集')+(q.within_budget===false&&q.points!=null?' · 超预算':''))).join('<br>')||'已知资源无需积分'))+
      warnings.map(w=>'<p class="hint">'+escHtml(w)+'</p>').join('');
  } catch(e) { if(seq===simulationId) output.textContent='预演失败 · '+e.message; }
}

async function submitSub(preview=false) {
  const title = (picked && (picked.title || picked.name)) || document.getElementById("qInput").value.trim();
  if (!title) return toast("请先点击选择海报或输入片名");
  const isMovie = picked && picked.media_type === "movie";
  let mode = addMode === "link" ? document.getElementById("linkMode").value : "search";
  let share_url = addMode === "link" ? document.getElementById("shareUrl").value.trim() : "";
  let share_password = addMode === "link" ? document.getElementById("sharePwd").value.trim() : "";
  let channels = [];

  if (addMode === "link" && !share_url) return toast("请先粘贴 115 分享 / 磁力 / 电驴链接");
  if (addMode === "search") {
    if (pickedMatchIdx >= 0 && dockMatches[pickedMatchIdx]) {
      const m = dockMatches[pickedMatchIdx];
      share_url = m.url || "";
      share_password = m.password || "";
      mode = isMovie ? "oneshot" : "share_watch";
    } else {
      mode = "search";
      channels = selectedChannels;
    }
  }

  const libVal = document.getElementById("libSelect").value;
  const totalVal = document.getElementById("totalEps").value;
  try {
    const body = {
        target_episodes: isMovie ? null : episodeList("targetEpisodes"),
        title,
        kind: isMovie ? "movie" : "tv",
        year: picked && (picked.year || picked.release_year) ? Number(picked.year || picked.release_year) : null,
        tmdb_id: picked && (picked.tmdb_id || picked.external_id || picked.id) ? Number(picked.tmdb_id || picked.external_id || picked.id) : null,
        poster_url: (picked && picked.poster_url) || "",
        library_id: libVal ? Number(libVal) : null,
        season: Number(document.getElementById("seasonNum").value || 1),
        total_episodes: totalVal ? Number(totalVal) : null,
        mode, share_url, share_password, channels, providers:readChoices("dockProviders"),
        is_anime: Boolean(picked && picked.is_anime),
        has_homonym_conflict: Boolean(picked && picked.has_homonym_conflict),
        allow_multi_season: isMovie ? false : Boolean(document.getElementById("dockMultiSeason").checked),
        best_version: Boolean(document.getElementById("dockBestVersion").checked),
    };
    if (preview) return simulate(null,body);
    const sub = await api("/subscriptions", {body});
    clearPick();
    showView("subs");
    toast(`已添加《${title}》，正在检查资源...`);
    await refresh();
    checkOne(sub.id);
  } catch (e) { toast("创建失败: " + e.message); }
}

async function checkOne(id, body) {
  try {
    toast("正在检查更新...");
    const r = await api(`/subscriptions/${encodeURIComponent(id)}/check`, { method: "POST", body });
    toast(r.landed && r.landed.length ? `新入库 ${r.landed.length} 个文件` : "检查完成，暂无新文件");
    await refresh();
  } catch (e) { toast("检查失败: " + e.message); await refresh(); }
}

async function delSub(id) {
  if (!await uiConfirm("确定删除该订阅？（不会删除 115 网盘中已入库的文件）", { title: "删除订阅", danger: true })) return;
  await api(`/subscriptions/${encodeURIComponent(id)}`, { method: "DELETE" });
  toast("订阅已删除"); await refresh();
}

async function runPoll() {
  toast("开始全量轮询...");
  try {
    const r = await api("/poll", { method: "POST" });
    toast(`轮询完成：检查 ${r.checked} 部，新入库 ${r.landed}`);
    await refresh();
  } catch (e) { toast("轮询失败: " + e.message); }
}

const DEFAULT_TG = ["GWEB115Push","dianying4k","vip115hot","QukanMovie","Channel_Shares_115"];
function fillDefaultTg() {
  const el = document.getElementById("sTg");
  const curLines = el.value.split(/[\n,]+/).map(x => x.trim()).filter(Boolean);
  const existingChs = new Set(curLines.map(l => l.split("=")[0].trim().replace(/^@/, "")));
  const merged = [...curLines];
  DEFAULT_TG.forEach(ch => { if (!existingChs.has(ch)) merged.push(ch); });
  el.value = merged.join("\n");
  toast(`已填入 ${merged.length} 个频道，点击下方「保存设置」生效`);
}

const providerLabels = {pansou:"PanSou",tg:"TG",re0:"RE0",nullbr:"Nullbr"};
const providerFields = "provider_min_interval pansou_src pansou_plugins pansou_channels re0_base_url re0_client_id re0_proxy_base re0_proxy_secret re0_app_secret re0_access_token re0_refresh_token re0_unlock_mode re0_max_points_per_unlock re0_daily_points_budget re0_checkin_hour nullbr_base_url nullbr_app_id nullbr_api_key nullbr_max_pages".split(" ");
const elById = id => document.getElementById(id);
function moveProvider(btn, delta) {
  const row = btn.parentElement;
  if (delta < 0 && row.previousElementSibling) row.previousElementSibling.before(row);
  if (delta > 0 && row.nextElementSibling) row.nextElementSibling.after(row);
}
function providerInputs(s) {
  elById('providerList').innerHTML = [...new Set([...s.provider_order,...Object.keys(providerLabels)])]
    .filter(k => Object.hasOwn(providerLabels,k)).map(k => `<div style="display:flex;gap:8px;align-items:center;margin:6px 0">
    <label style="flex:1;margin:0"><input style="width:auto" type="checkbox" value="${k}" ${s.enabled_providers.includes(k)?'checked':''}> ${providerLabels[k]}</label>
    <button class="btn" aria-label="上移" onclick="moveProvider(this,-1)">↑</button><button class="btn" aria-label="下移" onclick="moveProvider(this,1)">↓</button></div>`).join('');
  for (const k of providerFields) {
    const input = elById(k);
    input.value = Array.isArray(s[k]) ? s[k].join(', ') : (s[k] ?? '');
    if (input.type==='password') input.defaultValue = input.value;
  }
  elById('callbackUrl').value = location.origin + BASE + '/providers/re0/oauth/callback';
  activeAuth=s.re0_auth_mode || 'oauth';
  const isMp=activeAuth==='mp';
  const status=elById('authStatus');
  status.className='capsule';
  status.textContent=s.re0_authorized ? (isMp?'MP':activeAuth==='proxy'?'代理':'OAuth')+' · 已保存' : '待授权';
  elById('proxyForget').hidden=!s.re0_proxy_saved;
  elById('mpReuse').hidden=isMp || !s.re0_mp_saved;
  elById('mpForget').hidden=!s.re0_mp_saved;
  elById('oauthReuse').hidden=!isMp || !s.re0_app_secret || !s.re0_access_token;
  elById('oauthStop').hidden=isMp;
  elById('budgetNote').textContent=(policyNames[s.re0_unlock_mode]||'仅免费')+' · 今日含预占 '+(s.re0_today_used||0)+' / '+(s.re0_daily_points_budget??50);
  if (elById('re0_auto_checkin')) elById('re0_auto_checkin').checked = s.re0_auto_checkin !== false;

}
function providerData() {
  const rows = [...document.querySelectorAll('#providerList input')];
  const data = {provider_order:rows.map(r=>r.value),enabled_providers:rows.filter(r=>r.checked).map(r=>r.value)};
  for (const k of providerFields) {
    const el = elById(k), value = el.value.trim();
    if (el.type==='password' && (value==='***' || value===el.defaultValue)) continue;
    data[k] = ['pansou_channels','pansou_plugins'].includes(k) ? value.split(/[,，\s]+/).filter(Boolean) : el.type==='number' ? Number(value) : value;
  }
  if (elById('re0_auto_checkin')) data.re0_auto_checkin = Boolean(elById('re0_auto_checkin').checked);
  return data;
}
let importMode='paste', activeAuth='oauth';
function resetImport() {
  for (const id of ['mpConfig','mpSecret','mpAccess','mpRefresh']) elById(id).value='';
  elById('mpRotate').checked=false;
  toggleRotation();
}
function toggleRotation() {
  elById('refreshField').hidden=!elById('mpRotate').checked;
  if (elById('refreshField').hidden) elById('mpRefresh').value='';
}
function setImportMode(mode) {
  resetImport();
  elById('mpDiagnosis').textContent='';
  importMode=mode;
  for (const key of ['Paste','Pair']) {
    const active=mode===key.toLowerCase();
    elById('mp'+key+'Box').hidden=!active;
    elById('mp'+key).classList.toggle('active',active);
  }
}
function extractMp(raw,rotate=false) {
  let parsed;
  try {parsed=JSON.parse(raw);} catch {throw Error('无法解析 JSON，请粘贴完整的插件配置。');}
  const stack=[parsed], pairs=[], missing=new Set();
  let cookie=false;
  while (stack.length) {
    const node=stack.pop();
    if (!node||typeof node!=='object') continue;
    for (const [key,value] of Object.entries(node)) {
      if (/cookie/i.test(key)&&value) cookie=true;
      if (value&&typeof value==='object') stack.push(value);
    }
    const [secret,access]=[node.hdhive_api_key,node.hdhive_access_token];
    if ([secret,access].some(v=>typeof v==='string'&&v.includes('*'))) throw Error('检测到 * 脱敏字段，请使用未脱敏的原始值。');
    if (secret&&access) pairs.push(node);
    else if (secret||access) missing.add(secret?'Access Token':'OpenAPI Secret');
  }
  if (pairs.length>1||(!pairs.length&&missing.size>1)) throw Error('发现多组配置，须选择同一账号下的完整双字段。');
  if (!pairs.length) {
    if (missing.size) throw Error('缺少 '+[...missing][0]+'，请在同一对象内补全。');
    throw Error((cookie?'仅检测到 Cookie 会话':'未找到影巢授权')+'，需要 OpenAPI Secret 和 Access Token。');
  }
  const keys=['hdhive_api_key','hdhive_access_token'];
  if(rotate) keys.push('hdhive_refresh_token');
  const fields={};
  for(const key of keys) {
    const value=pairs[0][key];
    if(typeof value!=='string'||!/^([!-~]){1,8192}$/.test(value.trim())||value.includes('*'))
      throw Error(key==='hdhive_refresh_token'?'缺少有效的未脱敏刷新令牌。':'授权字段格式异常，请检查原始配置。');
    fields[key]=value.trim();
  }
  return {fields,message:(pairs[0]===parsed?'顶层配置':'嵌套 JSON')+' · 已提取 Secret 和 Access Token，等待验证'};
}
function diagnoseMp() {
  const out=elById('mpDiagnosis'), value=elById('mpConfig').value;
  try {out.textContent=value?extractMp(value,elById('mpRotate').checked).message:'';}
  catch(e) {out.textContent=e.message;}
}
function importFields() {
  try {
    const raw=importMode==='paste'?elById('mpConfig').value:JSON.stringify({
      hdhive_api_key:elById('mpSecret').value,hdhive_access_token:elById('mpAccess').value,
      hdhive_refresh_token:elById('mpRefresh').value});
    const result=extractMp(raw,elById('mpRotate').checked);
    elById('mpDiagnosis').textContent=result.message;
    return result.fields;
  } catch(e) {elById('mpDiagnosis').textContent=e.message;throw e;}
  finally {resetImport();}
}
async function changeProfile(action) {
  if (!settingsReady) return toast('请等设置读取完成');
  if (action==='forget' && !await uiConfirm('移除本地 MP 凭据？自建 OAuth 凭据仍会保留。', { title: '移除授权', danger: true })) return;
  const btn=elById('mpSubmit');
  if (btn.disabled) return;
  btn.disabled=true;
  btn.textContent='处理中…';
  try {
    const fields=action==='import'?importFields():{};
    await api('/providers/re0/profile',{body:{action,...fields}});
    await Promise.all([loadSettings(),refresh()]);
    if(action==='import') elById('mpDiagnosis').textContent='双字段验证通过 · 授权已保存';
    toast(action==='forget'?'已移除 MP 凭据':action==='oauth'?'已切换至自建 OAuth':'影巢只读验证通过 · MP 授权已保存');
    return true;
  } catch(e) {toast(e.message);}
  finally {btn.disabled=false;btn.textContent='验证并导入';}
}
async function testRe0() {
  const btn=elById('testRe0'), label=elById('authStatus');
  btn.disabled=true;
  label.textContent='检测中…';
  try {
    await api('/settings/test-re0',{method:'POST'});
    label.textContent=(activeAuth==='mp'?'MP':activeAuth==='proxy'?'代理':'OAuth')+' · 验证通过';
    label.className='capsule live';
    toast('影巢只读查询成功');
  } catch(e) {label.className='capsule failed'; label.textContent='检测失败'; toast(e.message);}
  finally {btn.disabled=false;}
}
async function proxyAuthorize() {
  if (!settingsReady) return toast('请等设置读取完成');
  const btn=elById('proxyAuth'); btn.disabled=true; btn.textContent='处理中…';
  try {
    await api('/providers/re0/profile',{body:{action:'proxy'}});
    const result=await api('/providers/re0/oauth/start',{body:{callback:elById('callbackUrl').value,return_path:location.pathname}});
    const url=new URL(result.url);
    if (url.protocol!=='https:' || !url.hostname.includes('re0.me') && !url.hostname.includes('hdhive')) throw new Error('授权地址无效');
    window.open(result.url,'_blank'); toast('已打开影巢授权页，确认后自动返回');
  } catch(e) {toast(e.message);}
  finally {btn.disabled=false;btn.textContent='影巢代理一键授权';}
}
async function providerAction(action) {
  if (!settingsReady) return toast('请等设置读取完成');
  try {
    if (action==='stop') {
      if (!await uiConfirm('清除本地自建应用访问令牌和刷新令牌？', { title: '清除令牌', danger: true })) return;
      await api('/providers/re0/oauth/stop',{method:'POST'});
      await loadSettings();
      return toast('已清除自建应用令牌');
    }
    if (action==='nullbr') {
      if (!await saveSettings('nullbr')) return;
      await api('/settings/test-nullbr',{method:'POST'});
      return toast('Nullbr 只读查询成功');
    }
    const switchAuth=activeAuth==='mp';
    if (!await saveSettings('oauth')) return;
    if (switchAuth && !await changeProfile('oauth')) return;
    if (action==='oauth') return testRe0();
    const result = await api('/providers/re0/oauth/start',{body:{callback:elById('callbackUrl').value,return_path:location.pathname}});
    const url = new URL(result.url);
    if (url.protocol !== 'https:' || url.origin!==new URL(elById('re0_base_url').value).origin) throw new Error('授权地址无效');
    location.assign(url.href);
  } catch (e) { toast(e.message); }
}

async function resolveResource(idx, button) {
  const item = searchResItems[idx];
  if (!item?.slug || item.url || !['free','unlocked'].includes(item.fee)) return;
  button.disabled = true;
  try {
    const result = await api('/providers/re0/resolve',{body:{slug:item.slug}});
    Object.assign(item,result);
    if (searchResItems[idx] === item) renderResSearchBox(lastResSearchData);
    toast(result.url ? '已取得链接' : '当前需要积分，未执行解锁');
  } catch(e) { toast(e.message); button.disabled=false; }
}
async function clearPendingResource(idx, button) {
  const item = searchResItems[idx];
  if (!item?.slug || item.fee!=='pending') return;
  if (!await uiConfirm(`请先到影巢核对《${item.title}》（${item.slug}）的扣分记录。仅在确认未扣分时继续。解除后可再次解锁，今日预占积分仍保留。确认未扣分并解除？`, { title: '解除待核对拦截' })) return;
  button.disabled = true;
  try {
    await api('/providers/re0/pending/clear',{body:{slug:item.slug,confirmed_not_charged:true}});
    toast('已解除待核对状态，未重新解锁');
    if (searchResItems[idx] === item) await runResourceSearch();
  } catch(e) { toast(e.message); button.disabled=false; }
}
async function unlockResource(idx, button) {
  const item = searchResItems[idx];
  if (!item || item.fee !== 'locked' || !await uiConfirm(`确认消耗 ${item.points} 积分解锁《${item.title}》？`, { title: '积分解锁确认' })) return;
  button.disabled = true;
  try {
    const result = await api('/providers/re0/unlock',{body:{slug:item.slug,points:item.points,confirm:true}});
    Object.assign(item,result);
    renderResSearchBox(lastResSearchData);
    toast(item.url ? '解锁成功，点击「转存此链」即可匹配入库' : '解锁成功');
  } catch(e) { toast(e.message); button.disabled=false; }
}
function sourceChoices(id, selected=[]) {
  return `<div id="${id}" class="ch-chips">订阅来源（留空跟随全局）${Object.keys(providerLabels).map(k =>
    `<button type="button" class="ch-chip ${(selected||[]).includes(k)?'on':''}" data-provider="${k}" onclick="this.classList.toggle('on')">${providerLabels[k]}${state.enabled_providers?.includes(k)?'':' · 已停用'}</button>`).join('')}</div>`;
}
function readChoices(id) { return [...document.querySelectorAll('#'+id+' .on')].map(b=>b.dataset.provider); }
async function loadSettings() {
  settingsReady=false;
  resetImport();
  const s = await api("/settings");
  lastSettings = s;
  providerInputs(s);
  settingsReady=true;
  document.getElementById("sCd2Url").value = s.cd2_endpoint || "";
  document.getElementById("sCd2Token").value = s.cd2_token || "";
  document.getElementById("sCookie115").value = s.cookie_115 || "";
  const reuseEl = document.getElementById("sReuseStrmCookie");
  if (reuseEl) reuseEl.checked = Boolean(s.reuse_strm_cookie);
  const reuseHint = document.getElementById("sReuseStrmHint");
  if (reuseHint) {
    reuseHint.textContent = s.strm_cookie_available
      ? '115 STRM 账号已在线：勾选后，追更转存与云端整理 SHA1 补全将自动复用该凭据（留空上方 Cookie 即可）。'
      : '勾选后，115 STRM 扫码上线即可自动复用其 Cookie（当前 STRM 尚未检测到在线凭据，也可在上方单独扫码）。';
  }
  savedCleanupMode=s.staging_cleanup_mode||'keep_isolated';
  elById('cleanupMode').value=savedCleanupMode;
  document.getElementById("sStaging").value = s.staging_root || "/115open/_mc_staging";
  document.getElementById("sRootMap").value = s.cd2_root_map || "";
  document.getElementById("sPansouUrl").value = s.pansou_url || "";
  document.getElementById("sPansouUser").value = s.pansou_username || "";
  document.getElementById("sPansouPass").value = s.pansou_password || "";
  const aliases = s.tg_channel_aliases || {};
  document.getElementById("sTg").value = (s.tg_channels || []).map(ch => aliases[ch] ? `${ch}=${aliases[ch]}` : ch).join("\n");
  document.getElementById("sTgProxy").value = s.tg_proxy || "";
  document.getElementById("sMaxTransfer").value = s.max_transfer_per_sync ?? 10;
  document.getElementById("sUpgradeThreshold").value = s.upgrade_size_threshold_mb ?? 300;
  document.getElementById("sPreferRes").value = s.prefer_resolution || "";
  document.getElementById("sPreferSrc").value = s.prefer_source || "";
  document.getElementById("sDefaultBestVer").checked = Boolean(s.default_best_version);
  document.getElementById("sPreferChs").checked = Boolean(s.prefer_chinese_sub);
  document.getElementById("sFilterSpecials").checked = s.filter_specials !== false;

  const metaCount = Object.values(state.tg_channel_meta || {}).filter(m => m && m.fetched_title).length;
  const hint = document.getElementById("tgMetaCfgHint");
  if (hint) {
    hint.textContent = metaCount
      ? `已自动抓取 ${metaCount} 个频道中文名；如需自定义备注请写成「用户名=中文名」（手动备注优先级最高，永不被自动抓取覆盖）。`
      : `未手动备注的频道会在同步时自动抓取中文名（失败自动降级显示 @用户名，绝不覆盖手动备注）。`;
  }
}

async function saveSettings(scope='system') {
  if (!settingsReady) return toast('设置尚未加载完成');
  try {
    const rawLines = document.getElementById("sTg").value.split(/[\n,]+/).map(x => x.trim()).filter(Boolean);
    const tgChannels = [];
    const tgAliases = Object.create(null);
    for (const line of rawLines) {
      if (line.includes("=")) {
        const idx = line.indexOf("=");
        const ch = line.slice(0, idx).trim().replace(/^@/, "").split("/").pop();
        const alias = line.slice(idx + 1).trim();
        if (ch) {
          if (!tgChannels.includes(ch)) tgChannels.push(ch);
          if (alias) tgAliases[ch] = alias;
        }
      } else {
        const ch = line.replace(/^@/, "").split("/").pop();
        if (ch && !tgChannels.includes(ch)) tgChannels.push(ch);
      }
    }
    const fields = {
        ...providerData(),
        cd2_endpoint: document.getElementById("sCd2Url").value.trim(),
        cd2_token: document.getElementById("sCd2Token").value.trim(),
        cookie_115: document.getElementById("sCookie115").value.trim(),
        reuse_strm_cookie: Boolean(document.getElementById("sReuseStrmCookie")?.checked),
        staging_root: document.getElementById("sStaging").value.trim(),
        cd2_root_map: document.getElementById("sRootMap").value,
        pansou_url: document.getElementById("sPansouUrl").value.trim(),
        pansou_username: document.getElementById("sPansouUser").value.trim(),
        pansou_password: document.getElementById("sPansouPass").value.trim(),
        tg_channels: tgChannels,
        tg_channel_aliases: tgAliases,
        tg_proxy: document.getElementById("sTgProxy").value.trim(),
        max_transfer_per_sync: Math.max(1, Math.min(100, Number(document.getElementById("sMaxTransfer").value || 10))),
        upgrade_size_threshold_mb: Math.max(0, Math.min(50000, Number(document.getElementById("sUpgradeThreshold").value || 300))),
        prefer_resolution: document.getElementById("sPreferRes").value,
        prefer_source: document.getElementById("sPreferSrc").value,
        default_best_version: Boolean(document.getElementById("sDefaultBestVer").checked),
        prefer_chinese_sub: Boolean(document.getElementById("sPreferChs").checked),
        filter_specials: Boolean(document.getElementById("sFilterSpecials").checked),
    };
    const oauthKeys=['re0_client_id','re0_base_url','re0_app_secret','re0_access_token','re0_refresh_token'];
    const sourceKey=k=>providerFields.includes(k) || k==='re0_auto_checkin' || /^(enabled_providers|provider_order|pansou_|tg_)/.test(k);
    const body=Object.fromEntries(Object.entries(fields).filter(([k])=>{
      if (scope==='oauth') return oauthKeys.includes(k);
      if (scope==='nullbr') return k.startsWith('nullbr_');
      if (scope==='tg') return k.startsWith('tg_');
      if (scope==='sources') return sourceKey(k) && !oauthKeys.includes(k);
      return !sourceKey(k);
    }));
    if (scope==='system' && elById('cleanupMode').value!==savedCleanupMode) {
      body.staging_cleanup_mode=elById('cleanupMode').value;
    }
    if (body.staging_cleanup_mode==='permanent_after_verify' && !await uiConfirm('确定永久删除校验通过的任务目录及其中所有剩余文件？无法撤销。', { title: '开启永久清理', danger: true })) return false;
    if (scope==='sources' && body.re0_unlock_mode!=='free_only' && body.re0_unlock_mode!==state.re0_unlock_mode &&
        !await uiConfirm('启用积分解锁可能产生扣费，确认模式和上限均正确？', { title: '积分解锁模式确认' })) return false;
    await api('/settings',{method:'PUT',body});
    if (scope==='system') cd2Status='';
    elById('healthSummary').textContent='';
    elById('healthButton').textContent='七项体检';
    elById('healthButton').className='capsule';
    elById('healthButton').title='';
    elById('matrix').textContent='配置已更新，请重新体检。';
    toast('设置已保存');
    await Promise.all([refresh(),loadSettings()]);
    return true;
  } catch (e) { toast("保存失败: " + e.message); }
}

async function testTgProxy() {
  try {
    if (!await saveSettings('tg')) return;
    toast("正在测试 TG 公开频道连通性...");
    const r = await api("/settings/test-tg", { method: "POST" });
    if (r.ok) {
      toast(`TG 已连通（${r.latency_ms} ms${r.using_proxy ? " · 走代理" : " · 直连"}）${r.channel_title ? " · " + r.channel_title : ""}`);
    } else {
      toast(`TG 连通失败（${r.latency_ms} ms）：${r.error || "不可达"}`);
    }
  } catch (e) { toast("TG 测试失败: " + e.message); }
}

let qrTimer = null;
let qrSessionId = null;

function stop115Qr() {
  if (qrTimer) { clearTimeout(qrTimer); qrTimer = null; }
  qrSessionId = null;
  const box = document.getElementById("qrBox");
  if (box) box.style.display = "none";
}

async function start115Qr() {
  stop115Qr();
  const app = document.getElementById("sQrApp").value || "wechatmini";
  const box = document.getElementById("qrBox");
  const stEl = document.getElementById("qrStatus");
  box.style.display = "flex";
  stEl.textContent = "正在向 115 请求二维码...";
  try {
    const res = await api("/115/qr/start", { method: "POST", body: { app } });
    qrSessionId = res.session_id;
    document.getElementById("qrImg").src = res.png_data_url;
    stEl.textContent = "请使用手机 115 App 扫码...";
    poll115Qr();
  } catch (e) {
    stEl.textContent = "获取二维码失败: " + e.message;
  }
}

async function poll115Qr() {
  if (!qrSessionId) return;
  const sid = qrSessionId;
  try {
    const res = await api(`/115/qr/poll?session_id=${encodeURIComponent(sid)}`);
    if (qrSessionId !== sid) return;
    document.getElementById("qrStatus").textContent = res.message || "等待扫码...";
    if (res.state === "confirmed") {
      document.getElementById("sCookie115").value = "***";
      toast("115 扫码登录成功，Cookie 已加密保存");
      setTimeout(stop115Qr, 1500);
      return;
    }
    if (res.state === "expired" || res.state === "cancelled") {
      qrSessionId = null;
      return;
    }
    qrTimer = setTimeout(poll115Qr, 1800);
  } catch (e) {
    if (qrSessionId === sid) {
      document.getElementById("qrStatus").textContent = "轮询失败: " + e.message;
    }
  }
}

async function testCd2() {
  if (await saveSettings()) await probeCd2();
}

const TG_CHANNEL_NAMES = {
  GWEB115Push: "GWEB 115Push 更新频道",
  dianying4k: "4K影视屋(分屋) - 蓝光无损电影",
  vip115hot: "懒狗集中营 - 115影视分享",
  QukanMovie: "115影视资源分享频道",
  Channel_Shares_115: "Shares_115_Channel",
};

function tgChannelLabel(ch) {
  const aliases = (state && state.tg_channel_aliases) || {};
  if (aliases[ch]) return aliases[ch];
  const meta = (state && state.tg_channel_meta && state.tg_channel_meta[ch]) || null;
  if (meta && meta.fetched_title) return meta.fetched_title;
  return TG_CHANNEL_NAMES[ch] || `@${ch}`;
}

function fmtClock(ts) {
  return ts ? new Date(ts * 1000).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit", hour12: false }) : "--:--";
}

let activeTgChannel = "";
const openTgChannels = new Set();

function selectTgChannel(ch) {
  activeTgChannel = ch || "";
  if (activeTgChannel) openTgChannels.add(activeTgChannel);
  loadTgCache(false);
}

function toggleTgAccordion(ch) {
  if (openTgChannels.has(ch)) openTgChannels.delete(ch);
  else openTgChannels.add(ch);
  const el = document.querySelector(`.tg-acc[data-ch="${CSS.escape(ch)}"]`);
  if (el) el.classList.toggle("open", openTgChannels.has(ch));
}

function renderTgCard(it, idx) {
  const imgSrc = it.image_url ? `${BASE}/tg/image?url=${encodeURIComponent(it.image_url)}` : "";
  const safeTitle = escHtml(it.title || it.url || "");
  return `
    <div class="tg-card">
      <div class="tg-cover">
        ${imgSrc
          ? `<img src="${imgSrc}" loading="lazy" alt="" onerror="this.remove()">`
          : `<span class="tg-cover-ph">${escHtml(it.channel ? "@"+it.channel : "TG")}</span>`}
      </div>
      <div class="tg-body">
        <div>
          <div class="tg-title" title="${safeTitle}">${escHtml(it.title || it.url)}</div>
          <div class="tg-sub">
            <span class="tg-badge">${escHtml((it.link_type || "115").toUpperCase())}</span>
            ${it.from_live ? '<span class="tg-badge" style="background:rgba(16,185,129,.22);color:var(--ok)">历史</span>' : ''}
            <span>${fmtTime(it.synced_at)}</span>
          </div>
          <div class="tg-url" title="${escHtml(it.url || "")}">${it.password ? `提取码: ${escHtml(it.password)} · ` : ""}${escHtml(it.url || "")}</div>
        </div>
        <div class="tg-actions">
          <button class="btn" onclick="copyTgLink(${idx})">复制</button>
          <button class="btn primary" onclick="useTgItem(${idx}, 'search')">订阅</button>
          <button class="btn" onclick="useTgItem(${idx}, 'oneshot')">转存</button>
        </div>
      </div>
    </div>`;
}

async function loadTgCache(live = false) {
  const q = (document.getElementById("tgFilter").value || "").trim();
  const useLive = Boolean(live && q);
  if (live && !q) {
    toast("请先输入片名再搜频道历史");
    return;
  }
  const params = new URLSearchParams();
  if (q) params.set("q", q);
  if (activeTgChannel) params.set("channel", activeTgChannel);
  if (useLive) params.set("live", "1");
  params.set("limit", "200");
  const qs = params.toString() ? `?${params.toString()}` : "";
  const metaEl = document.getElementById("tgMeta");
  if (useLive) {
    metaEl.style.color = "";
    metaEl.textContent = `正在实时检索 TG 频道历史「${q}」...`;
  }
  try {
    const res = await api("/tg/items" + qs);
    if (res.channel_meta) state.tg_channel_meta = res.channel_meta;
    const counts = res.channel_counts || {};
    const allChs = [...new Set([...(state.tg_channels || []), ...Object.keys(counts)])];

    const sel = document.getElementById("tgChSelect");
    if (sel) {
      sel.innerHTML = `<option value="">所有频道 (${escHtml(res.all_total ?? res.total)})</option>` +
        allChs.map(ch => `<option value="${escHtml(ch)}" ${activeTgChannel === ch ? "selected" : ""}>${escHtml(tgChannelLabel(ch))} (${escHtml(counts[ch] || 0)})</option>`).join("");
    }

    const meta = res.meta;
    const errs = useLive ? (res.live_errors || []) : ((meta && meta.errors) || []);
    const errText = errs.length
      ? " · 失败: " + errs.map(e => `@${e.channel}(${e.error})`).join("; ")
      : "";
    metaEl.style.color = errText ? "var(--err)" : "";
    const intervalSec = (state.poll_interval_minutes || 30) * 60;
    if (useLive) {
      metaEl.textContent = `共命中 ${res.total} 条（频道历史实时命中 ${res.live_added || 0} 条）${errText}`;
    } else if (meta && meta.at) {
      metaEl.textContent = `上次更新: ${fmtClock(meta.at)}　　下次更新: ${fmtClock(meta.at + intervalSec)}　　共 ${res.all_total ?? res.total} 条${errText}`;
    } else {
      metaEl.textContent = `尚未同步 TG 频道 · 点击右上角「立即同步」拉取资源`;
    }

    const list = res.items || [];
    window._tgItems = list;
    const byChannel = new Map();
    const visibleChs = activeTgChannel ? [activeTgChannel] : allChs;
    visibleChs.forEach(ch => byChannel.set(ch, []));
    list.forEach((it, idx) => {
      const ch = it.channel || "unknown";
      if (!byChannel.has(ch)) byChannel.set(ch, []);
      byChannel.get(ch).push({ it, idx });
    });

    const box = document.getElementById("tgList");
    if (!visibleChs.length) {
      box.innerHTML = '<div class="empty">尚未配置 TG 频道，请先在「数据源与授权」中添加。</div>';
      return;
    }

    const autoOpen = Boolean(q || activeTgChannel);
    const groupsHtml = [...byChannel.entries()]
      .filter(([, arr]) => !q || arr.length > 0)
      .map(([ch, arr]) => {
        const isOpen = autoOpen ? arr.length > 0 : openTgChannels.has(ch);
        const label = tgChannelLabel(ch);
        const initial = (label.replace(/^@/, "")[0] || "T").toUpperCase();
        const bodyHtml = arr.length
          ? `<div class="tg-list">${arr.map(({ it, idx }) => renderTgCard(it, idx)).join("")}</div>`
          : `<div class="empty" style="padding:18px 0">该频道暂无缓存消息，可点击右上角「立即同步」或输入片名回车搜全历史。</div>`;
        return `
          <div class="tg-acc ${isOpen ? "open" : ""}" data-ch="${escHtml(ch)}">
            <button type="button" class="tg-acc-head" onclick="toggleTgAccordion(${jsArg(ch)})">
              <div class="tg-acc-left">
                <span class="tg-acc-ico">${escHtml(initial)}</span>
                <span class="tg-acc-name">${escHtml(label)}</span>
                <span class="tg-acc-count">(${arr.length}条消息)</span>
              </div>
              <span class="tg-acc-arrow">▼</span>
            </button>
            <div class="tg-acc-body">${bodyHtml}</div>
          </div>`;
      }).join("");

    box.innerHTML = groupsHtml || (
      q && !useLive
        ? `<div class="empty">本地缓存未命中「${escHtml(q)}」，点击「搜频道历史」或直接按回车可检索 TG 频道全历史。</div>`
        : '<div class="empty">暂无匹配的 TG 资源。</div>'
    );
  } catch (e) { toast("读取 TG 资源失败: " + e.message); }
}

async function syncTgNow() {
  toast("正在增量同步 TG 公开频道...");
  try {
    const r = await api("/tg/sync", { method: "POST" });
    if (r.channel_meta) state.tg_channel_meta = r.channel_meta;
    if (r.errors && r.errors.length) {
      toast(`同步部分失败：${r.errors.map(e => `@${e.channel}: ${e.error}`).join("; ")}`);
    } else {
      toast(`同步完成：${r.synced_channels} 个频道，新增 ${r.added} 条，共缓存 ${r.total} 条`);
    }
    await loadTgCache();
  } catch (e) { toast("同步失败: " + e.message); }
}

async function copyTgLink(idx) {
  const it = (window._tgItems || [])[idx];
  if (!it || !it.url) return;
  const text = it.password && !it.url.includes("password=") ? `${it.url} 提取码: ${it.password}` : it.url;
  try {
    await navigator.clipboard.writeText(text);
    toast("已复制资源链接");
  } catch (_) {
    toast(text);
  }
}

const FAKE_BOOK_RE = /(?:频道|分享|推送|资源|合集|置顶|公告|推荐|影视屋|影院|集中营|发布页|备用|防走丢|更新通知|机器人|群组)/;
const PROTECTED_YEAR_TITLES = new Set(["2012", "1917", "1942", "1984", "2001", "2046", "2049", "1900"]);

function extractCleanTitle(rawTitle, rawUrl) {
  const stripNoise = (s) => {
    let t = String(s || "").trim();
    t = t.replace(/[\p{Extended_Pictographic}\uFE0F\u200D\u2600-\u27BF]/gu, " ");
    t = t.replace(/https?:\/\/\S+|ed2k:\/\/\S+|magnet:\?\S+/gi, " ");
    t = t.replace(/^(?:\s*#[^\s#]+)+\s*/g, "");
    let usedBook = false;
    for (const bm of t.matchAll(/《([^《》]{1,60})》/g)) {
      const cand = bm[1].trim();
      if (cand && !FAKE_BOOK_RE.test(cand)) {
        t = cand;
        usedBook = true;
        break;
      }
    }
    if (!usedBook) {
      t = t.replace(/^(?:\s*[【\[（(][^】\]）)]{1,24}[】\]）)])+\s*/g, "");
      t = t.trim().replace(/^(?:名称|片名|剧名|标题|资源名称|资源|电影|剧集|动漫|番剧|综艺)\s*[:：]\s*/i, "");
      const segs = t.split(/[|｜\/\n\r]+/).map(x => x.trim()).filter(Boolean);
      if (segs.length > 1) {
        const cjk = segs.find(x => /[\u4e00-\u9fff]/.test(x));
        t = cjk || segs[0];
      } else if (segs.length === 1) {
        t = segs[0];
      }
    }
    t = t.replace(/[\s._-]+(?:S\d{1,2}(?:E\d{1,3})?|EP?\d{1,3}|第[0-9一二三四五六七八九十两]+[季部集话期]|更新至.*|更至.*|全\d+[集话期]|4K|2160p|1080p|720p|HDR|DV|REMUX|WEB[-.]?DL|BluRay|HEVC|H\.?26[45]|x26[45]|AAC|国语|中字|双语|高码|原盘|无水印).*$/i, "");
    const parenY = t.match(/\s*[（(\[]\s*((?:19|20)\d{2})\s*[）)\]]\s*$/);
    if (parenY) {
      const before = t.slice(0, parenY.index).trim();
      if (before) t = before;
    }
    const bareY = t.match(/^(.*?)\s+((?:19|20)\d{2})\s*$/);
    if (bareY) {
      const prefix = bareY[1].trim();
      const yr = bareY[2];
      // Protect titles like 银翼杀手 2049 or pure year titles like 2012/1917
      if (prefix && !PROTECTED_YEAR_TITLES.has(yr) && Number(yr) <= 2030) {
        t = prefix;
      }
    }
    t = t.replace(/^[\s\-—:：,，.。·•★☆※▶▷►]+|[\s\-—:：,，.。·•★☆※（(\[【]+$/g, "").trim();
    return t;
  };

  for (const line of String(rawTitle || "").split(/[\r\n]+/)) {
    const cleaned = stripNoise(line);
    if (cleaned && /[\u4e00-\u9fffA-Za-z0-9]/.test(cleaned)) {
      return cleaned;
    }
  }

  const u = String(rawUrl || "");
  let fname = "";
  const ed2kM = u.match(/^ed2k:\/\/\|file\|([^|]+)\|/i);
  if (ed2kM) {
    try { fname = decodeURIComponent(ed2kM[1]); } catch (_) { fname = ed2kM[1]; }
  } else {
    const dnM = u.match(/[?&]dn=([^&]+)/i);
    if (dnM) {
      try { fname = decodeURIComponent(dnM[1].replace(/\+/g, " ")); } catch (_) { fname = dnM[1]; }
    }
  }
  if (fname) {
    fname = fname.replace(/\.[a-z0-9]{2,4}$/i, "").replace(/[._]+/g, " ");
    const cleaned = stripNoise(fname);
    if (cleaned && /[\u4e00-\u9fffA-Za-z0-9]/.test(cleaned)) {
      return cleaned;
    }
  }
  return "";
}

function useTgItem(idx, mode = "search") {
  const it = (window._tgItems || [])[idx];
  if (!it) return;
  showView("add");
  if (mode === "search") {
    setAddMode("search");
    document.getElementById("shareUrl").value = "";
    document.getElementById("sharePwd").value = "";
  } else {
    setAddMode("link");
    document.getElementById("shareUrl").value = it.url || "";
    document.getElementById("sharePwd").value = it.password || "";
    document.getElementById("linkMode").value = mode === "share_watch" ? "share_watch" : "oneshot";
  }
  const guess = extractCleanTitle(it.title, it.url);
  document.getElementById("qInput").value = guess;
  if (guess) {
    searchTmdb();
  } else {
    document.getElementById("qInput").focus();
  }
}

let mcBridgeData = null;
let mcBridgeFilter = "all";
let mcBridgeSelected = new Set();
let mcBridgeVisibleIds = [];
let mcBridgePageSize = 60;
let mcBridgeCfgInitFolded = false;

const BRIDGE_CLASS_TIPS = {
  cloud_checking: "正在搜索 115 网盘可用资源",
  cloud_landed: "已通过 115 网盘秒存，等待或已完成 MovieClaw 入库",
  cloud_reclaimed: "PT 超过等待时间仍未下到，已自动切回 115 网盘秒存",
  pt_fallback: "115 网盘暂时没找到符合门槛的免费源，已交由 PT 搜索下载；超时未下到会自动再查网盘",
  pt_downloading: "检测到 PT 正在下载中，网盘自动让路不冲突",
  completed: "MovieClaw 已全部入库，无需再处理",
  unreleased: "该电影尚未上映，自动轮询已跳过不占名额，待上映后自动开始查网盘",
  exempt: "已手动排除，不走网盘优先，按 MovieClaw 原样走 PT",
  paused_user: "你在 MovieClaw 里手动暂停了此订阅，分流已自动跳过",
  pending: "尚未查过 115 网盘，等待自动轮询或手动点「查网盘」",
};

function toggleBridgeScopeInputs() {
  const scope = elById("mbScope")?.value || "all";
  const isKind = scope === "kind";
  const wrap = elById("mbKindsWrap");
  const hint = elById("mbKindsHint");
  if (wrap) wrap.style.opacity = isKind ? "1" : "0.52";
  if (hint) hint.textContent = isKind ? "（已生效）" : "（选「仅指定类型」时生效）";
  const tv = elById("mbKindTv");
  const mv = elById("mbKindMovie");
  if (tv) tv.disabled = !isKind;
  if (mv) mv.disabled = !isKind;
}

function toggleBridgePaidInput() {
  const on = Boolean(elById("mbFirstCheckPaid")?.checked || elById("mbReclaimPaid")?.checked);
  const wrap = elById("mbReclaimMaxPtsWrap");
  const inp = elById("mbReclaimMaxPts");
  if (wrap) wrap.style.opacity = on ? "1" : "0.52";
  if (inp) inp.disabled = !on;
}

function updateBridgeCfgSummary(data) {
  const el = elById("bridgeCfgSummary");
  if (!el || !data) return;
  const scopeMap = { all: "全部订阅", kind: "按类型", selected: "指定订阅" };
  const paidTxt = data.first_check_allow_paid
    ? `优先免费·可花≤${data.reclaim_max_points ?? 2}分`
    : (data.reclaim_allow_paid ? `PT失败可花≤${data.reclaim_max_points ?? 2}分` : "仅免费");
  const parts = [
    data.enabled ? "已开启" : "未开启",
    scopeMap[data.scope || "all"] || "全部订阅",
    data.min_resolution ? `≥${data.min_resolution}` : "不限画质",
    data.reject_cam !== false ? "禁枪版" : "允许枪版",
    `${data.pt_reclaim_minutes || 120}分钟复查`,
    paidTxt,
  ];
  el.textContent = parts.join(" · ");
}

function setBridgeFilter(cls) {
  mcBridgeFilter = cls;
  mcBridgePageSize = 60;
  document.querySelectorAll("#bridgeFilterPills button").forEach(b => {
    b.setAttribute("aria-pressed", b.dataset.cls === cls ? "true" : "false");
  });
  renderMcBridgeList();
}

function resetBridgePageAndRender() {
  mcBridgePageSize = 60;
  renderMcBridgeList();
}

function showMoreBridgeItems(all = false) {
  mcBridgePageSize = all ? 99999 : mcBridgePageSize + 60;
  renderMcBridgeList();
}

function updateBridgeBatchBar() {
  const bar = elById("bridgeBatchBar");
  const n = mcBridgeSelected.size;
  if (bar) bar.style.display = n > 0 ? "flex" : "none";
  const lbl = elById("bridgeSelectedCount");
  if (lbl) lbl.textContent = `已选 ${n} 部（单次批量最多 50 部）`;
  const pageChk = elById("bridgeSelectPage");
  if (pageChk) {
    const batchIds = mcBridgeVisibleIds.slice(0, 50);
    pageChk.checked = batchIds.length > 0 && batchIds.every(id => mcBridgeSelected.has(id));
    pageChk.indeterminate = !pageChk.checked && batchIds.some(id => mcBridgeSelected.has(id));
  }
}

function clearBridgeSelection() {
  mcBridgeSelected.clear();
  renderMcBridgeList();
}

function toggleBridgeSelect(id, checked) {
  if (checked) mcBridgeSelected.add(Number(id));
  else mcBridgeSelected.delete(Number(id));
  updateBridgeBatchBar();
}

function toggleBridgeSelectAllVisible() {
  const batchIds = mcBridgeVisibleIds.slice(0, 50);
  const allSelected = batchIds.length > 0 && batchIds.every(id => mcBridgeSelected.has(id));
  if (allSelected) {
    mcBridgeVisibleIds.forEach(id => mcBridgeSelected.delete(id));
  } else {
    batchIds.forEach(id => mcBridgeSelected.add(id));
  }
  renderMcBridgeList();
}

function renderBridgeCheckDetailHtml(title, res) {
  const d = res.check_detail || {};
  const pNames = { tg: "TG 频道", re0: "影巢 RE0", pansou: "PanSou", nullbr: "Nullbr" };
  const pCounts = Object.entries(d.provider_counts || {}).map(([k, v]) => `${escHtml(pNames[k] || k)}：${Number(v)} 条`).join(" · ");
  const pErrors = Object.entries(d.provider_errors || {}).map(([k, v]) => `${escHtml(pNames[k] || k)}：${escHtml(v)}`).join("；");
  const decisionMap = {
    cloud_ready: "命中达标免费 115 资源，点「查网盘」将直接秒存",
    cloud_reclaim_ready: "PT 超时复查命中达标 115 资源，可立即切回网盘秒存",
    pt_fallback: "网盘暂无可用免费源，将交由 PT 搜索下载",
    completed: "MovieClaw 已收齐入库，无需处理",
    yield_to_pt: "PT 正在下载中，网盘自动让路",
  };
  return `<div style="display:grid;gap:10px;font-size:13.5px;line-height:1.6">
    <div><strong>${escHtml(title)}</strong></div>
    <div style="padding:10px 12px;border-radius:10px;background:var(--surface-2);border:1px solid var(--ring)">
      <div><strong>结论：</strong>${escHtml(decisionMap[res.decision] || res.reason || "已完成评估")}</div>
      <div style="margin-top:4px;color:var(--text-muted)">${escHtml(res.reason || "")}</div>
    </div>
    <div><strong>本次检索概览：</strong>原始候选 ${Number(d.candidates ?? res.cloud_candidates ?? 0)} 条 · 符合免费门槛 ${Number(d.matched ?? res.cloud_matched ?? 0)} 条${Number(d.quality_filtered ?? res.quality_filtered ?? 0) > 0 ? ` · 画质/枪版/中字过滤 ${Number(d.quality_filtered ?? res.quality_filtered)} 条` : ""}</div>
    ${pCounts ? `<div><strong>各数据源命中：</strong>${pCounts}</div>` : ""}
    ${pErrors ? `<div style="color:var(--warn)"><strong>数据源提示：</strong>${pErrors}</div>` : ""}
    <div style="font-size:12px;color:var(--text-faint)">提示：当前为「只查不存」模拟结果，不会写入 115 网盘、不消耗影巢积分、也不改动 MovieClaw 订阅状态。</div>
  </div>`;
}

function goto115QrSetup() {
  showView("cfg");
  setTimeout(() => {
    const btn = document.querySelector('#viewCfg button[onclick*="start115Qr"]');
    if (btn) {
      btn.scrollIntoView({ behavior: "smooth", block: "center" });
      btn.focus();
    }
  }, 80);
}

async function loadMcBridge() {
  const data = await api("/mc-bridge/state");
  mcBridgeData = data;
  elById("mbEnabled").checked = Boolean(data.enabled);
  elById("mbAutoPause").checked = data.auto_pause_pt !== false;
  if (elById("mbNotify")) elById("mbNotify").checked = data.notify !== false;
  if (!mcBridgeCfgInitFolded && elById("bridgeCfgCard")) {
    elById("bridgeCfgCard").open = !Boolean(data.enabled);
    mcBridgeCfgInitFolded = true;
  }
  elById("mbScope").value = data.scope || "all";
  elById("mbReclaimMin").value = data.pt_reclaim_minutes || 120;
  elById("mbBatchLimit").value = data.batch_limit || 8;
  elById("mbMinRes").value = data.min_resolution || "";
  elById("mbRejectCam").checked = data.reject_cam !== false;
  elById("mbRequireChs").checked = Boolean(data.require_chinese_sub);
  if (elById("mbFirstCheckPaid")) elById("mbFirstCheckPaid").checked = Boolean(data.first_check_allow_paid);
  elById("mbReclaimPaid").checked = Boolean(data.reclaim_allow_paid);
  elById("mbReclaimMaxPts").value = data.reclaim_max_points ?? 2;
  if (elById("mbUpgradeEnabled")) elById("mbUpgradeEnabled").checked = Boolean(data.upgrade_enabled);
  if (elById("mbUpgradeTarget")) elById("mbUpgradeTarget").value = data.upgrade_target || "2160p";
  const kinds = new Set(data.kinds || ["movie", "tv"]);
  elById("mbKindTv").checked = kinds.has("tv");
  elById("mbKindMovie").checked = kinds.has("movie");
  toggleBridgeScopeInputs();
  toggleBridgePaidInput();
  updateBridgeCfgSummary(data);

  const warn = elById("bridgeWarn");
  const cfgWarns = Array.isArray(data.config_warnings) ? data.config_warnings : [];
  if (!data.ops_ready || data.fetch_error) {
    warn.style.display = "flex";
    warn.innerHTML = `<span>${escHtml(data.fetch_error || "部分 MovieClaw 订阅权限尚未批准，请在插件管理重新批准权限。")}</span>`;
  } else if (cfgWarns.length > 0) {
    const w0 = cfgWarns[0];
    warn.style.display = "flex";
    warn.innerHTML = `<span>${escHtml(w0.message || "")}</span>` +
      (w0.action === "goto_115_qr" ? `<button type="button" class="btn primary" onclick="goto115QrSetup()">去扫码登录 115</button>` : "");
  } else {
    warn.style.display = "none";
  }

  const m = data.metrics || {};
  const savedGb = (Number(m.saved_bytes || 0) / (1024 * 1024 * 1024)).toFixed(2);
  const mBox = elById("bridgeMetrics");
  if (mBox) {
    mBox.innerHTML = [
      `累计网盘秒存 <strong>${Number(m.saved_files || 0)}</strong> 个文件`,
      `约省本地流量 <strong>${savedGb} GB</strong>`,
      `失效源已跳过 <strong>${Number(m.dead_shares_skipped || 0)}</strong>（黑名单 ${Number(data.dead_shares_count || 0)}）`,
      `洗高码 <strong>${Number(m.cloud_upgrades || 0)}</strong>`,
      `自动补扫 <strong>${Number(m.auto_rescans || 0)}</strong> 次`,
    ].map(x => `<span class="capsule">${x}</span>`).join(" ");
  }

  const s = data.summary || {};
  elById("bridgeCount").textContent = `${s.in_scope || 0} / ${s.total || 0} 已接入`;
  const counts = {
    all: s.total || 0,
    pending: (s.pending || 0) + (s.cloud_checking || 0),
    pt_fallback: s.pt_fallback || 0,
    cloud_landed: s.cloud_landed || 0,
    cloud_reclaimed: s.cloud_reclaimed || 0,
    pt_downloading: s.pt_downloading || 0,
    completed: s.completed || 0,
    unreleased: s.unreleased || 0,
    paused_user: s.paused_user || 0,
    exempt: s.exempt || 0,
  };
  Object.entries(counts).forEach(([k, v]) => {
    const badge = document.querySelector(`#bridgeFilterPills [data-cnt="${k}"]`);
    if (badge) badge.textContent = String(v);
  });
  const unrelBtn = elById("bridgeFilterUnreleased");
  if (unrelBtn) unrelBtn.style.display = (counts.unreleased > 0 || mcBridgeFilter === "unreleased") ? "" : "none";
  const pausedBtn = elById("bridgeFilterPaused");
  if (pausedBtn) pausedBtn.style.display = (counts.paused_user > 0 || mcBridgeFilter === "paused_user") ? "" : "none";

  // Refresh top subtitle so "独立追更" and "智能分流" numbers are both clear
  if (typeof render === "function" && state && state.subscriptions) {
    const subs = state.subscriptions || [];
    const inbox = state.pending_inbox || [];
    const tvActive = subs.filter(x => x.kind === "tv" && x.status !== "completed");
    const mvActive = subs.filter(x => x.kind === "movie" && x.status !== "completed");
    const doneList = subs.filter(x => x.status === "completed");
    const lp = state.last_poll;
    const pollEl = elById("pollInfo");
    if (pollEl) {
      pollEl.textContent =
        `独立追更 ${subs.length} 部（剧集 ${tvActive.length} · 电影 ${mvActive.length} · 已完成 ${doneList.length}` +
        (inbox.length ? ` · 待确认 ${inbox.length}` : "") +
        `） · 智能分流 ${s.total || 0} 部` +
        (lp ? ` · 上次轮询 ${fmtTime(lp.at)}` : ` · 每 ${state.poll_interval_minutes || 30} 分钟自动轮询`);
    }
  }

  renderMcBridgeList();
}

function renderMcBridgeList() {
  const box = elById("bridgeList");
  const moreBar = elById("bridgeMoreBar");
  const shownHint = elById("bridgeShownHint");
  if (!box || !mcBridgeData) return;
  const kw = (elById("bridgeSearchInput")?.value || "").trim().toLowerCase();
  const onlyMissing = Boolean(elById("bridgeOnlyMissing")?.checked);
  const rows = (mcBridgeData.items || []).filter(it => {
    if (mcBridgeFilter !== "all") {
      if (mcBridgeFilter === "pending") {
        if (it.smart_class !== "pending" && it.smart_class !== "cloud_checking") return false;
      } else if (it.smart_class !== mcBridgeFilter) {
        return false;
      }
    }
    if (onlyMissing && Number((it.progress || {}).wanted || 0) <= 0) return false;
    if (kw && !String(it.title || "").toLowerCase().includes(kw)) return false;
    return true;
  });
  const visible = rows.slice(0, mcBridgePageSize);
  mcBridgeVisibleIds = visible.map(it => Number(it.mc_sub_id));
  updateBridgeBatchBar();
  if (shownHint) {
    shownHint.textContent = rows.length ? `显示 ${visible.length} / ${rows.length} 部` : "0 部";
  }
  if (!rows.length) {
    box.innerHTML = `<div style="padding:18px;text-align:center;color:var(--text-faint);font-size:13px">当前筛选条件下暂无订阅。</div>`;
    if (moreBar) moreBar.style.display = "none";
    return;
  }
  const badgeTone = {
    cloud_landed: "badge-ok",
    cloud_reclaimed: "badge-ok",
    pt_fallback: "badge-warn",
    pt_downloading: "",
    pending: "",
    completed: "badge-ok",
    exempt: "",
    paused_user: "badge-warn",
  };
  box.innerHTML = visible.map(it => {
    const p = it.progress || {};
    const imported = Number(p.imported || 0);
    const total = Number(p.total || 0);
    const wanted = Number(p.wanted || 0);
    const prog = `${imported}/${total} 已入库` + (wanted ? ` · 缺 ${wanted}` : "");
    const reclaimNote = it.smart_class === "pt_fallback" && it.reclaim_left_minutes > 0
      ? ` · 约 ${it.reclaim_left_minutes} 分钟后再查网盘` : "";
    const toggleAct = it.in_scope ? "exclude" : "include";
    const toggleLbl = it.in_scope ? "不走分流" : "恢复分流";
    const checked = mcBridgeSelected.has(Number(it.mc_sub_id)) ? "checked" : "";
    const tip = BRIDGE_CLASS_TIPS[it.smart_class] || "";
    const isCompleted = it.smart_class === "completed";
    const isFallback = it.smart_class === "pt_fallback";
    const isPaused = it.smart_class === "paused_user";
    const canUpgrade = imported > 0 || Number(it.cloud_landed_count || 0) > 0;
    const reasonTone = (it.smart_class === "cloud_landed" || it.smart_class === "cloud_reclaimed") ? "ok" : (isFallback ? "warn" : "");

    const btns = [];
    if (!isCompleted && !isPaused) {
      btns.push(`<button class="btn ghost" onclick="runMcBridgeAction(${it.mc_sub_id},'check_cloud',this)" title="立即查 115 网盘：有免费达标源直接秒存，暂无源则交由 PT">查网盘</button>`);
      btns.push(`<button class="btn" onclick="runMcBridgeAction(${it.mc_sub_id},'dry_run',this)" title="只查网盘看命中和过滤原因，不转存、不扣分">只查不存</button>`);
    }
    if (canUpgrade && !isPaused) {
      btns.push(`<button class="btn" onclick="runMcBridgeAction(${it.mc_sub_id},'check_upgrade',this)" title="检查网盘是否有更高画质的免费源可替换">洗高码</button>`);
    }
    if (!isCompleted && !isFallback && !isPaused && it.smart_class !== "pt_downloading") {
      btns.push(`<button class="btn" onclick="runMcBridgeAction(${it.mc_sub_id},'fallback_pt',this)" title="跳过本次网盘检查，直接让 MovieClaw 走 PT 搜索">直接走PT</button>`);
    }
    btns.push(`<button class="btn" onclick="openMcBridgeDetail(${it.mc_sub_id})">详情</button>`);
    btns.push(`<button class="btn" onclick="runMcBridgeAction(${it.mc_sub_id},'${toggleAct}',this)">${toggleLbl}</button>`);

    return `<div class="res-row bridge-card">
      <div class="bridge-card-top">
        <div class="bridge-card-main">
          <input type="checkbox" ${checked} onchange="toggleBridgeSelect(${it.mc_sub_id}, this.checked)" aria-label="选择订阅 #${it.mc_sub_id}">
          <span class="badge ${badgeTone[it.smart_class] || ""}" title="${escHtml(tip)}">${escHtml(it.smart_label)}</span>
          ${it.pipeline_label ? `<span class="badge ${it.pipeline_stage === "mc_imported" ? "badge-ok" : "badge-warn"}">${escHtml(it.pipeline_label)}</span>` : ""}
          <span class="tg-badge">${it.kind === "movie" ? "电影" : "剧集"}</span>
          <span class="res-row-title" style="min-width:140px"><strong>${escHtml(it.title || ("订阅 #" + it.mc_sub_id))}</strong>${it.year ? ` (${escHtml(it.year)})` : ""} <span style="font-size:11.5px;color:var(--text-faint)">#${it.mc_sub_id} · ${escHtml(prog)}${escHtml(reclaimNote)}</span></span>
        </div>
        <div class="bridge-card-actions">${btns.join("")}</div>
      </div>
      ${it.last_reason ? `<div class="bridge-reason ${reasonTone}">${escHtml(it.last_reason)}</div>` : ""}
    </div>`;
  }).join("");

  if (moreBar) {
    const left = rows.length - visible.length;
    if (left > 0) {
      moreBar.style.display = "flex";
      moreBar.innerHTML = `<span>已显示 ${visible.length} / ${rows.length} 部（还有 ${left} 部）</span>
        <button type="button" class="btn" onclick="showMoreBridgeItems(false)">再加载 60 部</button>
        <button type="button" class="btn" onclick="showMoreBridgeItems(true)">显示全部 ${rows.length} 部</button>`;
    } else {
      moreBar.style.display = "none";
    }
  }
}

async function openMcBridgeDetail(mcSubId) {
  const dlg = elById("simulation");
  const titleEl = elById("simTitle");
  const out = elById("simResult");
  if (!dlg || !out) return;
  titleEl.textContent = `订阅 #${mcSubId} · 缺集与分流详情`;
  out.innerHTML = `<p style="color:var(--text-muted)">正在读取缺集与下载器实时状态...</p>`;
  dlg.showModal();
  try {
    const d = await api(`/mc-bridge/subscriptions/${mcSubId}/detail`);
    const ws = d.wanted_summary || {};
    const missSeasons = Object.entries(ws.missing_by_season || {}).map(([s, eps]) =>
      `第 ${escHtml(s)} 季缺：${escHtml(eps.map(e => "E" + String(e).padStart(2, "0")).join(", "))}`
    ).join("<br>");
    const dlSeasons = Object.entries(ws.in_flight_by_season || {}).map(([s, eps]) =>
      `第 ${escHtml(s)} 季下载中：${escHtml(eps.map(e => "E" + String(e).padStart(2, "0")).join(", "))}`
    ).join("<br>");
    out.innerHTML = `
      <div style="display:grid;gap:8px;font-size:13px">
        <div><strong>${escHtml(d.title || ("订阅 #" + mcSubId))}</strong>${d.year ? ` (${escHtml(d.year)})` : ""} · <span class="badge">${escHtml(d.smart_label)}</span></div>
        <div>接管范围：${escHtml(d.scope_reason)} · MovieClaw 状态：${escHtml(d.mc_status)} · 在途下载：${d.active_downloads_ok ? `${d.active_downloads_count} 个` : "暂无法读取（已自动让路 PT）"}</div>
        <div>入库进度：已入库 ${Number(ws.imported || 0)} / 共 ${Number(ws.total || 0)} · 已播缺集 ${Number(ws.missing_count || 0)} · 下载中 ${Number(ws.in_flight || 0)}</div>
        ${missSeasons ? `<div style="padding:8px;border-radius:8px;background:var(--surface-2)">${missSeasons}</div>` : ""}
        ${dlSeasons ? `<div style="padding:8px;border-radius:8px;background:var(--surface-2)">${dlSeasons}</div>` : ""}
        <div>累计网盘秒存：${Number(d.cloud_landed_count || 0)} 个文件 · 切回网盘：${Number(d.cloud_reclaim_count || 0)} 次${d.reclaim_left_minutes > 0 ? ` · 距下次复查网盘约 ${d.reclaim_left_minutes} 分钟` : ""}</div>
        ${d.last_reason ? `<div class="bridge-reason" style="margin-left:0">最近记录：${escHtml(d.last_reason)}</div>` : ""}
      </div>`;
  } catch (e) {
    out.innerHTML = `<p style="color:var(--err)">读取失败：${escHtml(e.message)}</p>`;
  }
}

async function recoverPausedMcBridge() {
  try {
    const res = await api("/mc-bridge/recover-paused", { method: "POST" });
    toast(res.found ? `已恢复 ${(res.recovered || []).length}/${res.found} 条被插件暂缓的订阅` : "当前没有遗留暂缓的订阅，一切正常");
    await loadMcBridge();
  } catch (e) {
    toast("恢复失败 · " + e.message);
  }
}

async function runMcBridgeBatch(action) {
  const ids = Array.from(mcBridgeSelected).slice(0, 50);
  if (!ids.length) return toast("请先勾选要操作的订阅");
  toast(`正在对 ${ids.length} 部订阅执行批量操作...`);
  try {
    const res = await api("/mc-bridge/batch", { method: "POST", body: { action, ids } });
    toast(`批量完成：成功 ${res.ok_count || 0} / ${res.total || ids.length}`);
    mcBridgeSelected.clear();
    await loadMcBridge();
  } catch (e) {
    toast("批量操作失败 · " + e.message);
  }
}

async function saveMcBridgeSettings() {
  const kinds = [];
  if (elById("mbKindTv").checked) kinds.push("tv");
  if (elById("mbKindMovie").checked) kinds.push("movie");
  if (!kinds.length) return toast("至少保留一种媒体类型");
  const payload = {
    mc_bridge_enabled: elById("mbEnabled").checked,
    mc_bridge_auto_pause_pt: elById("mbAutoPause").checked,
    mc_bridge_scope: elById("mbScope").value,
    mc_bridge_kinds: kinds,
    mc_bridge_pt_reclaim_minutes: Number(elById("mbReclaimMin").value || 120),
    mc_bridge_batch_limit: Number(elById("mbBatchLimit").value || 8),
    mc_bridge_min_resolution: elById("mbMinRes").value || "",
    mc_bridge_reject_cam: elById("mbRejectCam").checked,
    mc_bridge_require_chinese_sub: elById("mbRequireChs").checked,
    mc_bridge_first_check_allow_paid: Boolean(elById("mbFirstCheckPaid")?.checked),
    mc_bridge_reclaim_allow_paid: elById("mbReclaimPaid").checked,
    mc_bridge_reclaim_max_points: Number(elById("mbReclaimMaxPts").value || 0),
    mc_bridge_notify: elById("mbNotify") ? elById("mbNotify").checked : true,
    mc_bridge_upgrade_enabled: elById("mbUpgradeEnabled") ? elById("mbUpgradeEnabled").checked : false,
    mc_bridge_upgrade_target: elById("mbUpgradeTarget") ? elById("mbUpgradeTarget").value : "2160p",
  };
  try {
    await api("/settings", { method: "PUT", body: payload });
    toast("智能分流策略已保存");
    await loadMcBridge();
  } catch (e) {
    toast("保存失败 · " + e.message);
  }
}

async function syncMcBridge(dryRun) {
  toast(dryRun ? "正在模拟试跑一轮（只查不存）..." : "正在执行一轮网盘优先分流...");
  try {
    const res = await api("/mc-bridge/sync", { method: "POST", body: { dry_run: dryRun } });
    if (res.error) return toast("分流未执行 · " + res.error);
    toast(`${dryRun ? "模拟试跑" : "本轮分流"}完成：检查 ${res.checked || 0} 部，${dryRun ? "网盘命中" : "网盘秒存"} ${res.landed || 0}，切回网盘 ${res.reclaimed || 0}，交由 PT ${res.pt_fallback || 0}`);
    await loadMcBridge();
  } catch (e) {
    toast("执行失败 · " + e.message);
  }
}

async function runMcBridgeAction(mcSubId, action, btn) {
  if (btn) btn.disabled = true;
  try {
    const res = await api(`/mc-bridge/subscriptions/${mcSubId}/action`, { method: "POST", body: { action } });
    if (action === "dry_run") {
      const dlg = elById("simulation");
      const titleEl = elById("simTitle");
      const out = elById("simResult");
      const item = (mcBridgeData?.items || []).find(x => Number(x.mc_sub_id) === Number(mcSubId));
      const label = item ? `${item.title}${item.year ? ` (${item.year})` : ""} · #${mcSubId}` : `订阅 #${mcSubId}`;
      if (dlg && titleEl && out) {
        titleEl.textContent = "只查不存 · 模拟结果";
        out.innerHTML = renderBridgeCheckDetailHtml(label, res);
        dlg.showModal();
      } else {
        toast(res.reason || `订阅 #${mcSubId} 模拟完成`);
      }
    } else {
      toast(res.reason || `订阅 #${mcSubId} 操作完成`);
      await loadMcBridge();
    }
  } catch (e) {
    toast(e.message);
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function runRe0Checkin(btn) {
  if (btn) btn.disabled = true;
  try {
    const r = await api("/providers/re0/checkin", { method: "POST" });
    toast(r.message || (r.checked_in ? "影巢签到成功" : "今日已签到"));
    await Promise.all([loadRe0Account(true), refresh()]);
  } catch (e) {
    toast("签到失败 · " + e.message);
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function loadRe0Account(force = false) {
  const bar = elById("proxyAccountBar");
  if (!bar) return;
  if (force) bar.textContent = "正在读取影巢账号状态…";
  try {
    const a = await api("/providers/re0/account" + (force ? "?refresh=1" : ""));
    if (!a || !a.available) {
      if (a && a.mode === "proxy") {
        bar.textContent = "影巢代理尚未授权，授权后自动展示积分与签到状态。";
      } else {
        if (force) {
          try { lastSettings = await api("/settings"); } catch (_) {}
        }
        if (lastSettings && lastSettings.re0_authorized) {
          const pts = Number(lastSettings.re0_checkin_points_today || 0);
          bar.textContent = lastSettings.re0_checkin_today
            ? `影巢签到状态：今日已签到${pts > 0 ? `（+${pts} 积分）` : ""}`
            : "影巢签到状态：今日未签到";
        } else {
          bar.textContent = "";
        }
      }
      return;
    }
    const parts = [];
    if (a.points !== null && a.points !== undefined) parts.push(`当前积分 ${Number(a.points)}`);
    if (a.level !== null && a.level !== undefined && a.level !== "") parts.push(`等级 ${a.level}`);
    if (a.checked_in_today !== null && a.checked_in_today !== undefined) parts.push(a.checked_in_today ? "今日已签到" : "今日未签到");
    if (a.days_left !== null && a.days_left !== undefined) parts.push(`授权剩余 ${Number(a.days_left)} 天`);
    if (a.is_blocked) parts.push("⚠ 账号受限");
    bar.textContent = "影巢代理状态：" + parts.join(" · ");
  } catch (e) {
    if (force) bar.textContent = "影巢状态读取失败 · " + e.message;
  }
}

const COMPANION_PLUGINS = [
  { id: "drive-rapid-first", label: "网盘秒传优先", shortLabel: "秒传优先", base: BASE + "/enhancements/drive-rapid-first" },
  { id: "jellyfin-video-as-movie", label: "其他库适配爆米花", shortLabel: "爆米花适配", base: BASE + "/enhancements/jellyfin-video-as-movie" },
];
const companionState = Object.create(null);
const companionRev = Object.create(null);
const companionBusy = Object.create(null);

function isValidCompanionSnapshot(data) {
  return Boolean(
    data &&
    typeof data === "object" &&
    !Array.isArray(data) &&
    typeof data.enabled === "boolean" &&
    typeof data.applied === "boolean"
  );
}

function setCompanionControlsBusy(pluginId, busy) {
  companionBusy[pluginId] = Boolean(busy);
  if (pluginId === "drive-rapid-first") {
    const t = elById("compRapidToggle");
    const r = elById("compRapidReset");
    if (t) t.disabled = Boolean(busy);
    if (r) r.disabled = Boolean(busy);
  } else if (pluginId === "jellyfin-video-as-movie") {
    const t = elById("compJellyfinToggle");
    if (t) t.disabled = Boolean(busy);
  }
}

async function companionApi(base, path, opts = {}) {
  const res = await fetch(base + path, {
    method: opts.method || (opts.body ? "POST" : "GET"),
    credentials: "same-origin",
    headers: opts.body ? { "Content-Type": "application/json" } : {},
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  let data = null;
  let validJson = false;
  try {
    data = await res.json();
    validJson = true;
  } catch (_) {
    data = null;
    validJson = false;
  }
  return { ok: res.ok, status: res.status, data, validJson };
}

function renderCompanionDeck() {
  const chips = elById("companionChips");
  const deck = elById("companionDeckCard");
  const rapidCard = elById("compRapidCard");
  const jfCard = elById("compJellyfinCard");
  if (!deck) return;

  const rapid = companionState["drive-rapid-first"];
  const jf = companionState["jellyfin-video-as-movie"];
  const hasRapid = Boolean(rapid && rapid.installed && isValidCompanionSnapshot(rapid.data));
  const hasJf = Boolean(jf && jf.installed && isValidCompanionSnapshot(jf.data));

  if (chips) {
    chips.textContent = "";
    const addChip = (text, cls) => {
      const b = document.createElement("button");
      b.type = "button";
      b.className = "capsule" + (cls ? " " + cls : "");
      b.textContent = text;
      b.title = "点击打开影音增强总控卡";
      b.onclick = () => openCompanionDeck();
      chips.appendChild(b);
    };
    if (hasRapid) {
      const d = rapid.data;
      const st = d.applied ? "运行中" : (d.native_supported ? "原生退让" : (d.enabled && !d.compatible ? "降级" : "已关闭"));
      addChip(`秒传优先 · ${st}`, d.applied || d.native_supported ? "live" : (d.enabled && !d.compatible ? "failed" : ""));
    }
    if (hasJf) {
      const d = jf.data;
      const st = d.applied ? "运行中" : (d.enabled && !d.compatible ? "降级" : "已关闭");
      addChip(`爆米花适配 · ${st}`, d.applied ? "live" : (d.enabled && !d.compatible ? "failed" : ""));
    }
  }

  deck.hidden = !(hasRapid || hasJf);

  if (rapidCard) {
    rapidCard.hidden = !hasRapid;
    if (hasRapid) {
      const d = rapid.data;
      const pill = elById("compRapidPill");
      const ver = elById("compRapidVer");
      const statsEl = elById("compRapidStats");
      const warnEl = elById("compRapidWarn");
      const btn = elById("compRapidToggle");
      if (ver) ver.textContent = d.version ? `v${d.version}` : "";
      if (pill) {
        if (d.applied) { pill.textContent = "已生效 · 秒传优先"; pill.className = "comp-pill on"; }
        else if (d.native_supported) { pill.textContent = "宿主原生退让"; pill.className = "comp-pill on"; }
        else if (d.enabled && !d.compatible) { pill.textContent = "安全降级"; pill.className = "comp-pill err"; }
        else { pill.textContent = "已关闭 · 原生顺序"; pill.className = "comp-pill"; }
      }
      const st = d.stats || {};
      const swept = Array.isArray(d.rapid_swept_libraries) ? d.rapid_swept_libraries : [];
      if (statsEl) {
        statsEl.textContent =
          `命中秒传 ${Number(st.rapid_hits || 0)} · 延后慢传 ${Number(st.deferred_slow_events || 0)} · ` +
          `跨库让路 ${Number(st.cross_library_yields || 0)} 次 · 已扫库 ${swept.length ? swept.join(", ") : "无"}`;
      }
      if (warnEl) {
        const errMsg = !d.compatible && d.compat_error ? String(d.compat_error) : "";
        warnEl.hidden = !errMsg;
        warnEl.textContent = errMsg;
      }
      if (btn) {
        btn.textContent = d.enabled ? "关闭秒传优先" : "开启秒传优先";
        btn.className = d.enabled ? "btn" : "btn primary";
        btn.onclick = () => toggleCompanion("drive-rapid-first", !d.enabled);
      }
    }
  }

  if (jfCard) {
    jfCard.hidden = !hasJf;
    if (hasJf) {
      const d = jf.data;
      const pill = elById("compJellyfinPill");
      const statsEl = elById("compJellyfinStats");
      const warnEl = elById("compJellyfinWarn");
      const btn = elById("compJellyfinToggle");
      if (pill) {
        if (d.applied) { pill.textContent = "已生效 · 爆米花可播"; pill.className = "comp-pill on"; }
        else if (d.enabled && !d.compatible) { pill.textContent = "安全降级"; pill.className = "comp-pill err"; }
        else { pill.textContent = "已关闭 · 原生 Video"; pill.className = "comp-pill"; }
      }
      const cur = d.current || {};
      if (statsEl) {
        const col = cur.jellyfin_collection || "-";
        const jt = cur.jellyfin_type || "-";
        const ct = cur.catalog_item_type || "-";
        const sc = cur.internal_scraped === false ? " · 内部保持未刮削" : "";
        statsEl.textContent = `当前映射：${col} / ${jt}（目录项 ${ct}）${sc}`;
      }
      if (warnEl) {
        const errMsg = !d.compatible && d.compat_error ? String(d.compat_error) : "";
        warnEl.hidden = !errMsg;
        warnEl.textContent = errMsg;
      }
      if (btn) {
        btn.textContent = d.enabled ? "关闭爆米花适配" : "开启爆米花适配";
        btn.className = d.enabled ? "btn" : "btn primary";
        btn.onclick = () => toggleCompanion("jellyfin-video-as-movie", !d.enabled);
      }
    }
  }
}

async function openCompanionDeck() {
  await showView("cfg");
  const deck = elById("companionDeckCard");
  if (deck && !deck.hidden) deck.scrollIntoView({ behavior: "smooth", block: "start" });
}

let compactFoldsInitialized = false;
function applyCompactSourceFolds() {
  if (!lastSettings) return;
  const mpPanel = elById("mpImportPanel");
  if (mpPanel && lastSettings.re0_auth_mode === "mp") mpPanel.open = true;
  if (compactFoldsInitialized) return;
  compactFoldsInitialized = true;
  if (typeof window !== "undefined" && window.innerWidth <= 760) {
    const enabled = new Set(lastSettings.enabled_providers || []);
    const ps = elById("pansouSourceCard");
    if (ps && !enabled.has("pansou")) ps.open = false;
    const nb = elById("nullbrSourceCard");
    if (nb && !enabled.has("nullbr")) nb.open = false;
  }
}

async function loadCompanionPlugins(showFeedback = false) {
  const btn = elById("compRefreshBtn");
  if (btn) btn.disabled = true;
  try {
    const targets = COMPANION_PLUGINS.filter((p) => !companionBusy[p.id]);
    const skippedBusy = COMPANION_PLUGINS.length - targets.length;
    const results = await Promise.allSettled(
      targets.map(async (p) => {
        const rev = (companionRev[p.id] || 0) + 1;
        companionRev[p.id] = rev;
        const res = await companionApi(p.base, "/status");
        return { p, rev, res };
      })
    );
    let anyLoaded = false;
    let anyError = false;
    for (const item of results) {
      if (item.status !== "fulfilled") {
        anyError = true;
        continue;
      }
      const { p, rev, res } = item.value;
      if (companionRev[p.id] !== rev || companionBusy[p.id]) continue;
      if (res.ok && res.validJson && isValidCompanionSnapshot(res.data)) {
        companionState[p.id] = { installed: true, data: res.data };
        anyLoaded = true;
      } else if (res.status === 404 || res.status === 401 || res.status === 403) {
        companionState[p.id] = { installed: false, status: res.status };
      } else {
        anyError = true;
      }
    }
    renderCompanionDeck();
    if (showFeedback) {
      if (anyError && !anyLoaded) toast("联动插件状态刷新失败，请稍后重试");
      else if (anyError) toast("部分联动插件状态刷新失败");
      else if (!anyLoaded && skippedBusy > 0) toast("联动插件正在操作中，请稍后再刷新");
      else toast(anyLoaded ? "联动插件状态已刷新" : "未检测到可访问的联动插件");
    }
  } catch (e) {
    if (showFeedback) toast("状态刷新失败 · " + e.message);
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function toggleCompanion(pluginId, nextEnabled) {
  const p = COMPANION_PLUGINS.find((x) => x.id === pluginId);
  if (!p || companionBusy[pluginId]) return;
  const target = nextEnabled === null
    ? !(companionState[pluginId] && companionState[pluginId].data && companionState[pluginId].data.enabled)
    : Boolean(nextEnabled);
  const rev = (companionRev[pluginId] || 0) + 1;
  companionRev[pluginId] = rev;
  setCompanionControlsBusy(pluginId, true);
  try {
    const res = await companionApi(p.base, "/toggle", { method: "POST", body: { enabled: target } });
    if (!res.ok || !res.validJson || !isValidCompanionSnapshot(res.data)) {
      const detail = (res.data && typeof res.data.detail === "string" && res.data.detail)
        || (res.ok ? "返回数据异常" : ("HTTP " + res.status));
      toast(`${p.label} 切换失败 · ${detail}`);
      return;
    }
    if (companionRev[pluginId] === rev) {
      companionState[pluginId] = { installed: true, data: res.data };
      renderCompanionDeck();
    }
    toast(`${p.label}已${target ? "开启" : "关闭"}`);
  } catch (e) {
    toast(`${p.label} 切换失败 · ` + e.message);
  } finally {
    setCompanionControlsBusy(pluginId, false);
  }
}

async function resetRapidSwept() {
  const p = COMPANION_PLUGINS.find((x) => x.id === "drive-rapid-first");
  if (!p || companionBusy[p.id]) return;
  const rev = (companionRev[p.id] || 0) + 1;
  companionRev[p.id] = rev;
  setCompanionControlsBusy(p.id, true);
  try {
    const res = await companionApi(p.base, "/reset-swept", { method: "POST" });
    if (!res.ok || !res.validJson || !isValidCompanionSnapshot(res.data)) {
      const detail = (res.data && typeof res.data.detail === "string" && res.data.detail)
        || (res.ok ? "返回数据异常" : ("HTTP " + res.status));
      toast("重置已扫库失败 · " + detail);
      return;
    }
    if (companionRev[p.id] === rev) {
      companionState[p.id] = { installed: true, data: res.data };
      renderCompanionDeck();
    }
    toast(`已清空本轮已扫库缓存（${Number(res.data.cleared || 0)} 个库）`);
  } catch (e) {
    toast("重置已扫库失败 · " + e.message);
  } finally {
    setCompanionControlsBusy(p.id, false);
  }
}
