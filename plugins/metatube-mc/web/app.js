"use strict";
const $ = id => document.getElementById(id);
const base = "/api/v1/plugins/metatube-mc/";
let offset = 0, itemId = 0, ticket = "", busy = false, generation = 0, configured = false, running = false;
let libraryId = 0;
function selectedLibraries() { return [...document.querySelectorAll("#libraries input:checked")].map(node => Number(node.value)); }
function error(value) { $("error").textContent = value; $("error").hidden = !value; }
async function api(path, body) {
  const response = await fetch(base + path, {
    method: body ? "POST" : "GET", credentials: "same-origin", cache: "no-store",
    headers: body ? {"Content-Type": "application/json"} : {},
    body: body ? JSON.stringify(body) : undefined
  });
  const result = await response.json();
  if (!response.ok || result.success === false) {
    const message = result.detail || result.message || `HTTP ${response.status}`;
    throw new Error(typeof message === "string" ? message : JSON.stringify(message));
  }
  return result.data ?? result;
}
function controls() {
  $("batch").disabled = busy || running || !configured || !selectedLibraries().length;
  $("stop").disabled = busy || !running;
  $("library").disabled = busy || running;
  document.querySelectorAll("#libraries input").forEach(node => { node.disabled = busy || running; });
  $("preview").disabled = busy || running || !configured || !itemId;
  $("run").disabled = busy || running || !ticket;
  $("file").disabled = busy || running;
  $("number").disabled = busy || running;
  $("provider").disabled = busy || running;
}
async function action(fn) {
  if (busy) return;
  busy = true; controls(); error("");
  try { await fn(); } catch (e) { error(e.message); }
  finally { busy = false; controls(); }
}
function clearPreview() { ticket = ""; $("result").hidden = true; controls(); }
async function status() {
  const value = await api("status");
  configured = value.configured; running = value.running;
  $("connection").textContent = configured ? "后端已配置" : "请在插件设置填写后端地址和 Token";
  const last = value.last_run;
  const phases = {idle:"暂无任务",running:"获取资料中",batch_running:"批量处理中",completed:"批量完成",stopped:"已停止",writing:"写入中",refreshing:"等待 MC 刷新",succeeded:"已验证",needs_check:"待核验",failed:"失败",interrupted:"已中断"};
  $("task-text").textContent = `${phases[last.phase] || last.phase} · ${last.message || ""}`;
  $("counts").textContent = last.processed === undefined ? "" : `已处理 ${last.processed} · 成功 ${last.succeeded} · 失败 ${last.failed} · 跳过 ${last.skipped} · 待核验 ${last.needs_check}`;
  $("errors").replaceChildren();
  for (const row of last.errors || []) {
    const li = document.createElement("li");
    li.textContent = `库 ${row.library_id} / 条目 ${row.media_item_id}：${row.message}`;
    $("errors").append(li);
  }
  $("detail-link").hidden = !last.detail_url;
  if (last.detail_url) $("detail-link").href = last.detail_url;
  controls();
}
async function load() {
  await status();
  if (!libraryId) return;
  const value = await api(`items?library_id=${libraryId}&offset=${offset}`);
  $("items").replaceChildren();
  if (!value.items.length) $("items").textContent = "暂无视频";
  for (const row of value.items) {
    const button = document.createElement("button");
    button.className = "item" + (row.media_item_id === itemId ? " active" : "");
    button.textContent = row.title;
    button.onclick = () => action(async () => {
      if (running) throw new Error("请等待当前任务完成");
      const revision = ++generation;
      clearPreview(); itemId = row.media_item_id; $("selected").textContent = row.title;
      document.querySelectorAll(".item").forEach(node => node.classList.toggle("active", node === button));
      const data = await api(`files?library_id=${libraryId}&media_item_id=${itemId}`);
      if (revision !== generation) return;
      $("file").replaceChildren();
      for (const file of data.files) {
        const option = document.createElement("option");
        option.value = file.id; option.textContent = file.file_name; option.dataset.number = file.number;
        $("file").append(option);
      }
      $("number").value = $("file").selectedOptions[0]?.dataset.number || "";
    });
    $("items").append(button);
  }
  $("prev").disabled = offset === 0;
  $("next").disabled = !value.has_more;
  $("page").textContent = String(offset / 30 + 1);
}
async function preview(provider = "") {
  clearPreview();
  const value = await api("preview", {
    library_id: libraryId,
    media_item_id: itemId, file_id: Number($("file").value),
    number: $("number").value, provider
  });
  ticket = value.ticket;
  $("title").textContent = value.title;
  $("meta").textContent = `${value.number} · ${value.provider} · ${value.cloud ? "网盘纳管" : "本地文件"}`;
  $("warnings").textContent = value.warnings.join("；");
  $("paths").replaceChildren();
  for (const path of Object.values(value.paths)) {
    const li = document.createElement("li"); li.textContent = path; $("paths").append(li);
  }
  $("provider").replaceChildren();
  for (const name of new Set(value.candidates.map(row => row.provider))) {
    const option = document.createElement("option"); option.value = option.textContent = name;
    option.selected = name === value.provider; $("provider").append(option);
  }
  $("poster").src = value.poster;
  $("poster").onerror = () => error("海报预览失败，请检查后端图片接口");
  $("result").hidden = false;
}
$("refresh").onclick = () => action(load);
$("search").onsubmit = event => { event.preventDefault(); action(() => preview()); };
$("file").onchange = () => { clearPreview(); $("number").value = $("file").selectedOptions[0]?.dataset.number || ""; };
$("number").oninput = clearPreview;
$("provider").onchange = () => action(() => preview($("provider").value));
$("run").onclick = () => action(async () => {
  if (!confirm("在所选库写入同名 NFO、海报和背景图，并刷新此条目。已有外来文件不会覆盖。确认执行？")) return;
  await api("run", {ticket}); clearPreview(); await status();
});
$("prev").onclick = () => action(async () => { offset = Math.max(0, offset - 30); await load(); });
$("next").onclick = () => action(async () => { offset += 30; await load(); });
$("batch").onclick = () => action(async () => {
  await api("batch", {library_ids: selectedLibraries()});
  clearPreview(); await status();
});
$("stop").onclick = () => action(async () => { await api("stop", {}); await status(); });
$("library").onchange = () => action(async () => {
  libraryId = Number($("library").value); offset = 0; itemId = 0;
  clearPreview(); $("file").replaceChildren(); $("number").value = ""; $("selected").textContent = "尚未选择文件";
  await load();
});
action(async () => {
  const value = await api("libraries");
  for (const row of value.libraries) {
    const label = document.createElement("label"), checkbox = document.createElement("input");
    checkbox.type = "checkbox"; checkbox.value = row.id; checkbox.onchange = controls;
    label.append(checkbox, document.createTextNode(row.name)); $("libraries").append(label);
    const option = document.createElement("option"); option.value = row.id; option.textContent = row.name;
    $("library").append(option);
  }
  libraryId = Number($("library").value);
  await load();
});
setInterval(() => { if (!busy && !document.hidden) status().catch(e => error(e.message)); }, 3000);
