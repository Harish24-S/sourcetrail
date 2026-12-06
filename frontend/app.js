const STAGES = [
  ["split", "Break down", "A Gemini agent (Google ADK) breaks the claim into statements you can actually check."],
  ["ledger", "Sweep", "TinySet, TinySearch and TinyFetch log every page that repeats it: who, when, exact words, link."],
  ["trace", "Backtrack", "TinyResearch and a citation walk follow the sources back to the earliest primary one."],
  ["verify", "Proof-check", "Plain code, no AI: is the quote really on the page, is the link alive, are dates in order?"],
  ["verdict", "Rule", "Gemini compares each step to the origin: faithful, rounded, changed, misquoted, or no origin."],
  ["show", "Map", "The full trail as a timeline, with every model and tool call traced."],
];
const EXAMPLES = [
  "Einstein said we only use 10% of our brains.",
  "Goldfish have a three-second memory.",
  "We swallow eight spiders a year in our sleep.",
  "Lightning never strikes the same place twice.",
];
const FLAG_LABEL = { matches: "Faithful", rounded: "Rounded", changed: "Changed", misquoted: "Misquoted", debunks: "Debunks it", no_original_source: "No origin found" };

const $ = (s) => document.querySelector(s);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

let state = { statements: [], active: 0, spans: [], t0: 0, timer: null, es: null };

/* ---------- pipeline strip ---------- */
function renderPipeline() {
  $("#pipeline").innerHTML = STAGES.map(([id, name, desc], i) => `
    <div class="stage" id="st-${id}">
      <div class="n">0${i + 1}</div><div class="st" id="sts-${id}"></div>
      <h3>${name}</h3><p>${desc}</p><div class="sum" id="sum-${id}"></div>
    </div>`).join("");
}
function setStage(id, status, summary) {
  const el = $(`#st-${id}`);
  if (!el) return;
  el.className = `stage ${status}`;
  $(`#sts-${id}`).textContent = { running: "WORKING", done: "DONE ✓", error: "FAILED" }[status] || "";
  if (summary) $(`#sum-${id}`).textContent = summary;
}

/* ---------- run ---------- */
$("#examples").innerHTML = EXAMPLES.map((e) => `<button type="button" class="chip">${esc(e)}</button>`).join("");
$("#examples").addEventListener("click", (e) => { if (e.target.classList.contains("chip")) $("#claim").value = e.target.textContent; });

$("#form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const claim = $("#claim").value.trim();
  if (!claim) return;
  $("#go").disabled = true;
  $("#go").textContent = "Following…";
  try {
    const r = await fetch("/api/check", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ claim, deep_ledger: $("#deepLedger").checked, deep_trace: $("#deepTrace").checked }),
    });
    if (!r.ok) throw new Error((await r.json()).detail || r.statusText);
    const { run_id } = await r.json();
    history.replaceState(null, "", `?run=${run_id}`);
    openRun(run_id, claim);
  } catch (err) {
    alert("Could not start the trail: " + err.message);
    resetBtn();
  }
});
function resetBtn() { $("#go").disabled = false; $("#go").textContent = "Follow the trail →"; }

function openRun(runId, claim) {
  if (state.es) state.es.close();
  clearInterval(state.timer);
  state = { statements: [], active: 0, spans: [], t0: Date.now(), timer: null, es: null };
  renderPipeline();
  $("#workspace").classList.remove("hidden");
  $("#claimText").textContent = claim || "";
  $("#log").innerHTML = ""; $("#spans").innerHTML = ""; $("#tabs").innerHTML = ""; $("#statement").innerHTML = "";
  $("#lfLink").classList.add("hidden");
  state.timer = setInterval(() => { $("#elapsed").textContent = Math.round((Date.now() - state.t0) / 1000) + "s"; }, 1000);
  $("#pipeline").scrollIntoView({ behavior: "smooth" });

  const es = new EventSource(`/api/runs/${runId}/stream`);
  state.es = es;
  es.onmessage = (m) => handle(JSON.parse(m.data));
  es.onerror = () => { es.close(); clearInterval(state.timer); resetBtn(); };
}

function handle(ev) {
  switch (ev.type) {
    case "stage":
      setStage(ev.stage, ev.status, ev.summary);
      addLog(`${ev.stage.toUpperCase()} · ${ev.status}${ev.summary ? " — " + ev.summary : ""}`, null, "stage");
      break;
    case "log": addLog(ev.msg, ev.sid); break;
    case "trace": addSpan(ev.span); break;
    case "state": state.statements = ev.statements; renderStatements(); break;
    case "error": addLog("ERROR " + ev.msg, null, "stage"); resetBtn(); clearInterval(state.timer); break;
    case "done": {
      const res = ev.result;
      if (!state.spans.length && res.spans) { STAGES.forEach(([id]) => setStage(id, "done", "")); res.spans.forEach(addSpan); (res.logs || []).forEach((l) => addLog(l.msg, l.sid)); }
      state.statements = res.statements; renderStatements();
      $("#claimText").textContent = res.claim;
      if (res.langfuse_url) { $("#lfLink").href = res.langfuse_url; $("#lfLink").classList.remove("hidden"); }
      clearInterval(state.timer); resetBtn(); loadHistory();
      if (state.es) state.es.close();
      break;
    }
  }
}

function addLog(msg, sid, cls = "") {
  const d = document.createElement("div");
  d.className = "l " + cls;
  d.innerHTML = (sid ? `<span class="s">${esc(sid)}</span>` : "") + esc(msg);
  const box = $("#log"); box.appendChild(d); box.scrollTop = box.scrollHeight;
}
function addSpan(s) {
  state.spans.push(s);
  const d = document.createElement("div");
  d.className = "span";
  d.innerHTML = `<div class="r"><span class="k ${s.kind}">${s.kind.toUpperCase()}</span><span class="nm">${esc(s.name)}</span>
    <span class="stg">${esc(s.stage)}</span><span class="ms">${(s.ms / 1000).toFixed(1)}s</span>${s.ok ? "" : '<span class="err">✕</span>'}</div>`;
  d.addEventListener("click", () => {
    const open = d.querySelector("pre");
    if (open) { open.remove(); return; }
    const pre = document.createElement("pre");
    pre.textContent = `${s.model ? "model: " + s.model + "\n" : ""}${s.error ? "ERROR: " + s.error + "\n\n" : ""}IN:  ${s.input ?? "—"}\n\nOUT: ${s.output ?? "—"}`;
    d.appendChild(pre);
  });
  const box = $("#spans"); box.appendChild(d); box.scrollTop = box.scrollHeight;
}

/* ---------- statements ---------- */
function renderStatements() {
  const sts = state.statements;
  if (!sts.length) return;
  if (state.active >= sts.length) state.active = 0;
  $("#tabs").innerHTML = sts.map((s, i) => {
    const v = s.verdict?.verdict;
    return `<button class="tab ${i === state.active ? "active" : ""}" data-i="${i}"><span class="sid">${s.id.toUpperCase()}</span>
      <span>${esc(s.text)}</span>${v ? `<span class="badge f-${v}">${esc(FLAG_LABEL[v] || v)}</span>` : ""}</button>`;
  }).join("");
  $("#tabs").querySelectorAll(".tab").forEach((b) => b.addEventListener("click", () => { state.active = +b.dataset.i; renderStatements(); }));
  $("#statement").innerHTML = renderStatement(sts[state.active]);
}

function renderStatement(s) {
  const v = s.verdict;
  const verdictHtml = v
    ? `<div class="verdict"><span class="vlabel f-${v.verdict}">${esc(FLAG_LABEL[v.verdict] || v.verdict).toUpperCase()}</span>
        <h2>${esc(v.headline)}</h2><p>${esc(v.explanation)}</p>
        <p class="dim"><b>Your version vs the origin:</b> ${esc(v.claim_vs_origin)}</p></div>`
    : `<div class="verdict"><div class="pending">Still following the trail for “${esc(s.text)}”</div>
        ${s.figures?.length ? `<p class="dim">Figures to check: ${s.figures.map(esc).join(", ")}</p>` : ""}
        ${s.attributed_to ? `<p class="dim">Attributed to: ${esc(s.attributed_to)}</p>` : ""}</div>`;

  const o = s.origin;
  const originHtml = o ? `
    <div class="node origin">
      <div class="node-h"><span class="date">${esc(o.date || "undated")}</span><span class="badge f-matches">ORIGIN</span>
        <span class="pub">${esc(o.publisher || host(o.url))}</span>${o.from_research ? '<span class="tag">TinyResearch</span>' : '<span class="tag">citation walk</span>'}
        <a class="url" href="${esc(o.url)}" target="_blank">${esc(o.url)}</a></div>
      <blockquote class="quote">${esc(o.wording || "(wording not extracted)")}</blockquote>
      ${o.reasoning ? `<div class="note">${esc(o.reasoning)}</div>` : ""}
      ${checks(o.checks)}
    </div>` : v ? `<div class="noorigin">No origin found. No candidate source passed the proof-check (quote on the page, live link, earliest date).</div>` : "";

  const rows = s.ledger || [];
  const rowsHtml = rows.map((r) => {
    const f = r.flag;
    return `<div class="node ${f ? "flag-" + f : ""}">
      <div class="node-h"><span class="date">${esc(r.date || "undated")}</span>
        ${f ? `<span class="badge f-${f}">${esc(FLAG_LABEL[f])}</span>` : ""}
        <span class="pub">${esc(r.publisher || host(r.url))}</span><span class="tag">${esc(r.found_by)}</span>
        <a class="url" href="${esc(r.url)}" target="_blank">${esc(r.url)}</a></div>
      <blockquote class="quote">${o?.wording ? diffHtml(o.wording, r.wording) : esc(r.wording)}</blockquote>
      ${r.note ? `<div class="note"><b>${esc(FLAG_LABEL[f] || "")}:</b> ${esc(r.note)}</div>` : ""}
      ${r.original_fragment || r.repeated_fragment ? `<div class="frag">origin: <s>${esc(r.original_fragment)}</s> → repeat: <u>${esc(r.repeated_fragment)}</u></div>` : ""}
      ${r.cited_source ? `<div class="frag">cites: ${esc(r.cited_source)}</div>` : ""}
      ${checks(r.checks)}
    </div>`;
  }).join("");

  const research = s.research || {};
  const chain = s.chain || [];
  const dropped = s.dropped || [];

  return `${verdictHtml}
    <div class="sec-h"><span>THE TRAIL · ORIGIN → REPEATS</span><span class="dim">${rows.length} verified repeat${rows.length === 1 ? "" : "s"}</span></div>
    <div class="timeline">${originHtml}${rowsHtml || (v ? "" : '<div class="empty">Sweeping the web for repeats…</div>')}</div>

    <div class="sec-h"><span>BEHIND THE VERDICT</span></div>
    <details class="box"><summary>RESEARCH BRIEF · ${esc(research.status || "—")}${research.citations ? ` · ${research.citations.length} citations` : ""}</summary>
      <div class="inner">${research.brief ? `<div class="brief">${esc(research.brief)}</div>` : `<div class="empty">${research.error ? esc(JSON.stringify(research.error)) : research.status === "skipped" ? "Deep research was off for this run." : "No brief yet."}</div>`}
      ${research.citations?.length ? `<div class="cits">${research.citations.map((c) => `<a href="${esc(c)}" target="_blank">${esc(c)}</a>`).join("")}</div>` : ""}</div></details>
    <details class="box"><summary>CITATION WALK · ${chain.length} hop${chain.length === 1 ? "" : "s"}</summary><div class="inner">
      ${chain.length ? chain.map((n) => `<div class="chain-row"><span class="h">#${n.hop}</span><div>
        <b>${esc(n.publisher || host(n.url))}</b> ${n.date ? `· ${esc(n.date)}` : ""} ${n.dead ? `<span class="badge f-misquoted">DEAD</span>` : n.is_primary ? `<span class="badge f-matches">PRIMARY</span>` : n.contains_claim ? `<span class="tag">repeats claim</span>` : `<span class="tag">no claim</span>`}
        ${n.wording ? `<div>“${esc(n.wording)}”</div>` : ""}<div class="small-url">${esc(n.url)} ← via ${esc(n.via)}</div></div></div>`).join("") : '<div class="empty">No cited links to walk.</div>'}
    </div></details>
    <details class="box"><summary>FAILED THE PROOF-CHECK · ${dropped.length}</summary><div class="inner">
      ${dropped.length ? dropped.map((d) => `<div class="drop-row"><span class="h">✕</span><div><b>${esc(d.publisher || host(d.url))}</b>${d.role === "origin" ? ' <span class="tag">origin candidate</span>' : ""} — ${esc(d.reason)}
        <div>“${esc((d.checks?.snapped_from || d.wording || "").slice(0, 300))}”</div><div class="small-url">${esc(d.url)}</div></div></div>`).join("") : '<div class="empty">Everything passed.</div>'}
    </div></details>`;
}

function checks(c) {
  if (!c) return "";
  const item = (ok, label) => `<span class="${ok === undefined ? "na" : ok ? "ok" : "bad"}">${ok === undefined ? "○" : ok ? "✓" : "✕"} ${label}</span>`;
  return `<div class="checks">${item(c.link_live, "LINK LIVE")}${item(c.quote_exact, "QUOTE ON PAGE")}${item(c.date_order, "DATE ORDER")}
    ${c.snapped_from ? '<span class="na">↺ QUOTE CORRECTED TO PAGE TEXT</span>' : ""}</div>`;
}
function host(u) { try { return new URL(u).hostname.replace(/^www\./, ""); } catch { return u || ""; } }

/* word-level diff: highlight words in the repeat that are not in the origin (LCS) */
function diffHtml(orig, rep) {
  const tok = (s) => (s || "").match(/\S+/g) || [];
  const key = (w) => w.toLowerCase().replace(/[^\p{L}\p{N}%$.]/gu, "").replace(/\.$/, "");
  const a = tok(orig).map(key), bRaw = tok(rep), b = bRaw.map(key);
  if (a.length * b.length > 250000) return esc(rep);
  const dp = Array.from({ length: a.length + 1 }, () => new Uint16Array(b.length + 1));
  for (let i = a.length - 1; i >= 0; i--) for (let j = b.length - 1; j >= 0; j--)
    dp[i][j] = a[i] === b[j] ? dp[i + 1][j + 1] + 1 : Math.max(dp[i + 1][j], dp[i][j + 1]);
  const keep = new Set();
  let i = 0, j = 0;
  while (i < a.length && j < b.length) {
    if (a[i] === b[j]) { keep.add(j); i++; j++; } else if (dp[i + 1][j] >= dp[i][j + 1]) i++; else j++;
  }
  let out = "", open = false;
  bRaw.forEach((w, k) => {
    const changed = !(keep.has(k) || !b[k]);
    if (changed && !open) { out += (k ? " " : "") + "<ins>" + esc(w); open = true; }
    else if (changed) out += " " + esc(w);
    else { out += (open ? "</ins>" : "") + (k ? " " : "") + esc(w); open = false; }
  });
  return out + (open ? "</ins>" : "");
}

/* ---------- history ---------- */
async function loadHistory() {
  try {
    const items = await (await fetch("/api/runs")).json();
    $("#historyWrap").classList.toggle("hidden", !items.length);
    $("#history").innerHTML = items.map((it) => `<div class="hist" data-id="${it.run_id}" data-claim="${esc(it.claim)}">
      <span class="c">${esc(it.claim)}</span>${(it.verdicts || []).map((v) => `<span class="badge f-${v || "none"}">${esc(FLAG_LABEL[v] || v || "?")}</span>`).join("")}</div>`).join("");
    $("#history").querySelectorAll(".hist").forEach((h) => h.addEventListener("click", () => {
      history.replaceState(null, "", `?run=${h.dataset.id}`);
      openRun(h.dataset.id, h.dataset.claim);
    }));
  } catch { /* ignore */ }
}

renderPipeline();
loadHistory();
const qp = new URLSearchParams(location.search).get("run");
if (qp) openRun(qp, "");
