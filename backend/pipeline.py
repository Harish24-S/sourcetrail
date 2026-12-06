"""The six-step SourceTrail pipeline: Break down → Sweep → Backtrack → Proof-check → Rule → Map."""
from __future__ import annotations

import asyncio
import os
import time
from typing import Any, Callable

from . import agents
from .tinyfish import TinyFish, gather_limited
from .tracing import Tracer
from .verify import (excerpt, iso, parse_date, quote_exists, short_links, snap_to_page,
                     url_key)

STAGES = ["split", "ledger", "trace", "verify", "verdict", "show"]


class Pipeline:
    def __init__(self, run_id: str, claim: str, emit: Callable[[dict], None],
                 deep_ledger: bool = True, deep_trace: bool = True):
        self.run_id = run_id
        self.claim = claim
        self._emit = emit
        self.deep_ledger = deep_ledger
        self.deep_trace = deep_trace
        self.tracer = Tracer(run_id, claim, emit)
        self.tf = TinyFish(tracer=self.tracer)
        self.pages: dict[str, dict] = {}       # url_key -> fetched page
        self.fetch_errors: dict[str, str] = {}  # url_key -> error code
        self.statements: list[dict] = []
        self.logs: list[dict] = []
        self.research_tasks: dict[str, asyncio.Task] = {}
        self.tinyset_timeout = int(os.environ.get("TINYSET_TIMEOUT", "240"))
        self.research_timeout = int(os.environ.get("TINYRESEARCH_TIMEOUT", "420"))

    # ---------------- event helpers ----------------
    def emit(self, ev: dict):
        self._emit(ev)

    def stage(self, stage: str, status: str, summary: str = ""):
        if status == "running":
            self.tracer.stage = stage
        self.emit({"type": "stage", "stage": stage, "status": status, "summary": summary, "t": time.time()})

    def log(self, msg: str, stage: str | None = None, sid: str | None = None):
        ev = {"type": "log", "stage": stage or self.tracer.stage, "sid": sid, "msg": msg, "t": time.time()}
        self.logs.append(ev)
        self.emit(ev)

    def push_state(self):
        self.emit({"type": "state", "statements": self.statements})

    # ---------------- fetching with cache ----------------
    async def fetch_pages(self, urls: list[str], statement: str) -> list[dict]:
        want = []
        for u in urls:
            k = url_key(u)
            if k not in self.pages and k not in self.fetch_errors and u not in want:
                want.append(u)
        if want:
            try:
                results, errors = await self.tf.fetch(want, links=True)
            except Exception as e:  # noqa: BLE001
                results, errors = [], [{"url": u, "error": str(e)[:80]} for u in want]
            for r in results:
                text = r.get("text") if isinstance(r.get("text"), str) else ""
                if not text.strip():
                    self.fetch_errors[url_key(r.get("url", ""))] = "empty_content"
                    continue
                page = {
                    "url": r.get("url"), "final_url": r.get("final_url") or r.get("url"),
                    "title": r.get("title"), "text": text, "date": r.get("published_date"),
                    "author": r.get("author"), "site": url_key(r.get("final_url") or r.get("url")).split("/")[0],
                    "links": r.get("links") or [],
                }
                self.pages[url_key(r.get("url", ""))] = page
                if r.get("final_url"):
                    self.pages[url_key(r["final_url"])] = page
            for e in errors:
                self.fetch_errors[url_key(e.get("url", ""))] = str(e.get("error") or "error")
        out = []
        for u in urls:
            p = self.pages.get(url_key(u))
            if p:
                p = dict(p)
                p["excerpt"] = excerpt(p["text"], statement)
                p["links_short"] = short_links(p["links"], p["final_url"])
                out.append(p)
        return out

    # ================= RUN =================
    async def run(self) -> dict:
        try:
            await self.step_split()
            if self.deep_trace:
                for st in self.statements:
                    self.research_tasks[st["id"]] = asyncio.create_task(self.research(st))
            await self.step_ledger()
            await self.step_trace()
            await self.step_verify()
            await self.step_verdict()
            self.stage("show", "running", "Rendering timeline")
            result = self.snapshot()
            self.stage("show", "done", "Timeline ready")
            self.tracer.finish({s["id"]: (s.get("verdict") or {}).get("verdict") for s in self.statements})
            result["langfuse_url"] = self.tracer.langfuse_url
            self.emit({"type": "done", "result": result})
            return result
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            if "RESOURCE_EXHAUSTED" in msg or isinstance(e, agents.ModelsExhausted):
                msg = "Gemini quota exhausted on every model in the fallback chain — try again later or use a paid key."
            self.emit({"type": "error", "msg": f"{type(e).__name__}: {msg[:600]}"})
            self.stage(self.tracer.stage, "error", msg[:160])
            raise
        finally:
            for t in self.research_tasks.values():
                if not t.done():
                    t.cancel()
            await self.tf.aclose()

    def snapshot(self) -> dict:
        return {"run_id": self.run_id, "claim": self.claim, "statements": self.statements,
                "spans": self.tracer.spans, "logs": self.logs}

    # ================= 01 SPLIT =================
    async def step_split(self):
        self.stage("split", "running", "Gemini ADK agent splitting the claim")
        res = await agents.split_claim(self.claim, self.tracer)
        self.statements = [
            {**s.model_dump(), "ledger": [], "dropped": [], "chain": [], "origin": None,
             "research": {"status": "pending" if self.deep_trace else "skipped"}, "verdict": None}
            for s in res.statements
        ]
        self.push_state()
        self.stage("split", "done", f"{len(self.statements)} checkable statement(s)")

    # ================= 02 LEDGER =================
    async def step_ledger(self):
        self.stage("ledger", "running", "Searching the web for every page that repeats it")
        await asyncio.gather(*(self.ledger_for(st) for st in self.statements))
        total = sum(len(s["ledger"]) for s in self.statements)
        self.push_state()
        self.stage("ledger", "done", f"{total} repeat(s) logged")

    async def ledger_for(self, st: dict):
        jobs = [self.ledger_search(st)]
        if self.deep_ledger:
            jobs.append(self.ledger_tinyset(st))
        await asyncio.gather(*jobs, return_exceptions=True)
        # de-duplicate by URL, keep first
        seen, rows = set(), []
        for r in st["ledger"]:
            page = self.pages.get(url_key(r["url"]))
            k = url_key(page["final_url"]) if page else url_key(r["url"])
            if k not in seen:
                seen.add(k)
                rows.append(r)
        st["ledger"] = rows

    async def ledger_search(self, st: dict):
        sid = st["id"]
        q = st["search_query"]
        res = await gather_limited([self.tf.search(q, "web"), self.tf.search(q, "news")])
        hits, seen = [], set()
        for batch in res:
            if isinstance(batch, Exception):
                self.log(f"Search error: {batch}", sid=sid)
                continue
            for h in batch:
                k = url_key(h.get("url", ""))
                if k and k not in seen:
                    seen.add(k)
                    hits.append(h)
        hits = hits[:9]
        self.log(f"TinySearch found {len(hits)} candidate pages for “{q}”", sid=sid)
        meta = {url_key(h["url"]): h for h in hits}
        pages = await self.fetch_pages([h["url"] for h in hits], st["text"])
        self.log(f"TinyFetch read {len(pages)}/{len(hits)} pages", sid=sid)
        if not pages:
            return
        for p in pages:
            m = meta.get(url_key(p["url"]), {})
            p["date"] = p.get("date") or m.get("date")
            p["site"] = m.get("site_name") or p.get("site")
        ext = await agents.extract_ledger(st["text"], pages, self.tracer)
        for e in ext.pages:
            if not e.repeats_claim or not e.exact_wording or e.page_index >= len(pages):
                continue
            p = pages[e.page_index]
            st["ledger"].append({
                "id": agents.new_id(), "url": p["url"], "title": p.get("title"),
                "publisher": e.publisher or p.get("site"),
                "date": iso(parse_date(e.published_date)) or iso(parse_date(p.get("date"))),
                "wording": e.exact_wording, "cited_source": e.cited_source, "cited_url": e.cited_url,
                "found_by": "TinySearch + TinyFetch", "stance": e.stance,
            })
        self.log(f"{sum(1 for r in st['ledger'] if r['found_by'].startswith('TinySearch'))} pages repeat the statement", sid=sid)
        self.push_state()

    async def ledger_tinyset(self, st: dict):
        sid = st["id"]
        spec = {
            "name": f"SourceTrail sweep · {st['text'][:150]}",
            "description": (f"Web pages (news articles, blogs, fact-checks, reports) that repeat, report or quote the claim: "
                            f"\"{st['text']}\". One row per page."),
            "columns": [
                {"name": "url", "label": "URL", "type": "url", "is_primary_key": True,
                 "retrieval_hint": "Canonical URL of the page that repeats the claim"},
                {"name": "publisher", "label": "Publisher", "type": "string",
                 "retrieval_hint": "Name of the outlet or website", "is_primary_key": False},
                {"name": "published_date", "label": "Published date", "type": "date",
                 "retrieval_hint": "Publication date of the page", "format": "YYYY-MM-DD", "is_primary_key": False},
                {"name": "exact_wording", "label": "Exact wording", "type": "string",
                 "retrieval_hint": "The sentence on the page that states the claim, copied verbatim", "is_primary_key": False},
                {"name": "cited_source", "label": "Cited source", "type": "string",
                 "retrieval_hint": "Who or what the page attributes the claim to", "is_primary_key": False},
            ],
        }
        try:
            ds = await self.tf.dataset_create(spec, target_rows=10)
        except Exception as e:  # noqa: BLE001
            self.log(f"TinySet unavailable: {str(e)[:160]}", sid=sid)
            return
        ds_id, run_id = ds["id"], (ds.get("run") or {}).get("id")
        self.log(f"TinySet dataset {ds_id[:8]}… populating (up to {self.tinyset_timeout}s)", sid=sid)
        n = 0

        async def consume():
            nonlocal n
            async for ev, data in self.tf.dataset_events(ds_id, run_id):
                if ev == "row" and not data.get("deleted"):
                    n += 1
                    d = data.get("data", {})
                    self.log(f"TinySet row: {d.get('publisher') or d.get('url')}", sid=sid)
                elif ev == "status":
                    self.log(f"TinySet status: {data.get('status')}", sid=sid)
                elif ev == "done":
                    return

        try:
            if run_id:
                await asyncio.wait_for(consume(), timeout=self.tinyset_timeout)
        except asyncio.TimeoutError:
            self.log(f"TinySet time budget reached with {n} rows — stopping the run", sid=sid)
            await self.tf.dataset_cancel(ds_id, run_id)
        except Exception as e:  # noqa: BLE001
            self.log(f"TinySet stream error: {str(e)[:120]}", sid=sid)
        try:
            rows = await self.tf.dataset_rows(ds_id)
        except Exception as e:  # noqa: BLE001
            self.log(f"TinySet rows error: {str(e)[:120]}", sid=sid)
            rows = []
        added = 0
        for r in rows:
            d = r.get("data", {})
            if not d.get("url") or not d.get("exact_wording"):
                continue
            st["ledger"].append({
                "id": agents.new_id(), "url": d["url"], "title": None, "publisher": d.get("publisher"),
                "date": iso(parse_date(d.get("published_date"))), "wording": d["exact_wording"],
                "cited_source": d.get("cited_source"), "cited_url": None, "found_by": "TinySet",
            })
            added += 1
        self.log(f"TinySet contributed {added} rows", sid=sid)
        self.push_state()

    # ================= 03 TRACE =================
    async def research(self, st: dict) -> dict:
        """TinyResearch deep run, started right after Split so it overlaps the ledger step."""
        sid = st["id"]
        q = (f"Trace this claim to its earliest, most primary original source: \"{st['text']}\". "
             "Follow citations from articles that repeat it back to the origin (the original study, dataset, "
             "official release, speech, interview or book). Report: the original source URL, publisher/author, "
             "publication date, and the original wording quoted verbatim. Note how the claim was rounded, "
             "changed or misquoted as it spread. If no original source can be found, say so explicitly.")
        info = st["research"]
        try:
            rid = await self.tf.research_start(q)
        except Exception as e:  # noqa: BLE001
            info.update(status="unavailable", error=str(e)[:200])
            self.log(f"TinyResearch unavailable: {str(e)[:160]}", stage="trace", sid=sid)
            return info
        info.update(status="RUNNING", run_id=rid, started=time.time())
        self.log(f"TinyResearch run {rid[:8]}… started", stage="trace", sid=sid)
        t0, last = time.time(), None
        try:
            while True:
                await asyncio.sleep(6)
                data = await self.tf.research_get(rid)
                status = data.get("status")
                if status != last:
                    info["status"] = status
                    last = status
                if status in ("COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"):
                    dr = data.get("deep_result") or {}
                    info.update(brief=dr.get("result") or "", citations=dr.get("citations") or [],
                                termination=dr.get("termination_reason"), error=data.get("error"))
                    self.log(f"TinyResearch {status.lower()} with {len(info['citations'])} citations",
                             stage="trace", sid=sid)
                    return info
                if time.time() - t0 > self.research_timeout:
                    await self.tf.research_cancel(rid)
                    info.update(status="TIMED_OUT (budget)", brief="", citations=[])
                    self.log("TinyResearch exceeded time budget — continuing with citation chase only",
                             stage="trace", sid=sid)
                    return info
        except asyncio.CancelledError:
            await self.tf.research_cancel(rid)
            raise
        except Exception as e:  # noqa: BLE001
            info.update(status="error", error=str(e)[:200], brief="", citations=[])
            return info

    async def step_trace(self):
        self.stage("trace", "running", "Following citations back to the earliest primary source")
        await asyncio.gather(*(self.trace_for(st) for st in self.statements))
        found = sum(1 for s in self.statements if s.get("origin"))
        self.push_state()
        self.stage("trace", "done", f"Origin candidate for {found}/{len(self.statements)} statement(s)")

    async def chase(self, st: dict, seed_url: str, via: str, max_hops: int = 2) -> list[dict]:
        nodes, url, seen = [], seed_url, set()
        for hop in range(max_hops):
            if not url or url_key(url) in seen:
                break
            seen.add(url_key(url))
            pages = await self.fetch_pages([url], st["text"])
            if not pages:
                nodes.append({"url": url, "via": via, "hop": hop, "dead": True,
                              "error": self.fetch_errors.get(url_key(url), "unreachable")})
                break
            p = pages[0]
            try:
                j = await agents.judge_hop(st["text"], p, self.tracer)
            except Exception as e:  # noqa: BLE001
                self.log(f"hop judge failed: {e}", sid=st["id"])
                break
            nodes.append({"url": p["url"], "title": p.get("title"), "via": via, "hop": hop,
                          "publisher": j.publisher or p.get("site"),
                          "date": iso(parse_date(j.published_date)) or iso(parse_date(p.get("date"))),
                          "wording": j.exact_wording, "contains_claim": j.contains_claim,
                          "is_primary": j.is_primary})
            if j.is_primary or not j.next_url:
                break
            via, url = p["url"], j.next_url
        return nodes

    async def trace_for(self, st: dict):
        sid = st["id"]
        seeds = []
        for r in st["ledger"]:
            if r.get("cited_url") and url_key(r["cited_url"]) not in {url_key(s[0]) for s in seeds}:
                seeds.append((r["cited_url"], r["url"]))
        # pages often name their source without linking it: search for the named source
        if len(seeds) < 2:
            names = []
            for r in st["ledger"]:
                n = (r.get("cited_source") or "").strip()
                if n and n.lower() not in {x.lower() for x in names}:
                    names.append(n)
            res = await gather_limited([self.tf.search(f"{n} {st['text']}"[:300]) for n in names[:2]])
            for n, hits in zip(names[:2], res):
                if isinstance(hits, list) and hits:
                    seeds.append((hits[0]["url"], f"search: {n}"))
        seeds = seeds[:3]
        self.log(f"Citation chase from {len(seeds)} seed link(s)", sid=sid)
        chains = await gather_limited([self.chase(st, u, via) for u, via in seeds], limit=3)
        for c in chains:
            if isinstance(c, list):
                st["chain"].extend(c)
        self.push_state()

        info = st["research"]
        task = self.research_tasks.get(sid)
        if task:
            if not task.done():
                self.log("Waiting for TinyResearch brief…", sid=sid)
            try:
                await task
            except Exception:  # noqa: BLE001
                pass
        brief, cits = info.get("brief") or "", info.get("citations") or []

        candidates = [
            {k: n.get(k) for k in ("url", "publisher", "date", "wording", "is_primary", "contains_claim")}
            for n in st["chain"] if not n.get("dead")
        ] + [
            {"url": r["url"], "publisher": r.get("publisher"), "date": r.get("date"),
             "wording": r.get("wording"), "cited_source": r.get("cited_source")}
            for r in st["ledger"]
        ]
        if not brief and not candidates:
            self.log("No brief and no candidates — no original source found", sid=sid)
            return
        pick = await agents.pick_origin(st["text"], brief, cits, candidates, self.tracer)
        st["origin_pick"] = pick.model_dump()
        if not pick.found or not pick.origin_url:
            self.log("Origin picker: no credible original source", sid=sid)
            return
        pages = await self.fetch_pages([pick.origin_url], st["text"])
        origin = {"url": pick.origin_url, "publisher": pick.publisher,
                  "date": iso(parse_date(pick.published_date)), "wording": pick.original_wording or "",
                  "reasoning": pick.reasoning, "from_research": pick.origin_url in cits}
        if pages:
            p = pages[0]
            origin["title"] = p.get("title")
            origin["date"] = origin["date"] or iso(parse_date(p.get("date")))
            if not origin["wording"] or not quote_exists(origin["wording"], p["text"]):
                try:
                    w = await agents.extract_wording(st["text"], p, self.tracer)
                    if w.exact_wording:
                        origin["wording"] = w.exact_wording
                    origin["publisher"] = origin["publisher"] or w.publisher
                    origin["date"] = origin["date"] or iso(parse_date(w.published_date))
                except Exception as e:  # noqa: BLE001
                    self.log(f"origin wording extraction failed: {e}", sid=sid)
        st["origin"] = origin
        self.log(f"Origin candidate: {origin.get('publisher') or origin['url']}", sid=sid)

    # ================= 04 VERIFY =================
    async def step_verify(self):
        self.stage("verify", "running", "Checking quotes word-for-word, links and dates in plain Python")
        need = []
        for st in self.statements:
            need += [r["url"] for r in st["ledger"]]
            if st.get("origin"):
                need.append(st["origin"]["url"])
        # fetch anything not yet read (TinySet rows, research origins)
        missing = [u for u in dict.fromkeys(need) if url_key(u) not in self.pages and url_key(u) not in self.fetch_errors]
        if missing:
            self.log(f"Fetching {len(missing)} unread page(s) for verification")
            await self.fetch_pages(missing, "")
        t0 = time.time()
        kept_total = dropped_total = 0
        for st in self.statements:
            self.verify_statement(st)
            kept_total += len(st["ledger"])
            dropped_total += len(st["dropped"])
        self.tracer.record(kind="check", name="verify.py (quotes · links · dates)",
                           input={"rows_checked": kept_total + dropped_total},
                           output={"kept": kept_total, "dropped": dropped_total},
                           ms=int((time.time() - t0) * 1000))
        self.push_state()
        self.stage("verify", "done", f"{kept_total} kept · {dropped_total} dropped")

    def _check_page(self, item: dict) -> dict:
        page = self.pages.get(url_key(item["url"]))
        checks = {"link_live": page is not None}
        if page is None:
            checks["link_error"] = self.fetch_errors.get(url_key(item["url"]), "not fetched")
            checks["quote_exact"] = False
            return checks
        ok = quote_exists(item.get("wording", ""), page["text"])
        if not ok and item.get("wording"):
            snapped = snap_to_page(item["wording"], page["text"])
            if snapped and quote_exists(snapped, page["text"]):
                checks["snapped_from"] = item["wording"]
                item["wording"] = snapped
                ok = True
        checks["quote_exact"] = ok
        if not item.get("date") and page.get("date"):
            item["date"] = iso(parse_date(page["date"]))
        return checks

    def verify_statement(self, st: dict):
        origin = st.get("origin")
        if origin:
            c = self._check_page(origin)
            origin["checks"] = c
            if not (c["link_live"] and c["quote_exact"]):
                reason = "origin link dead" if not c["link_live"] else "origin wording not found on page"
                st["dropped"].append({**origin, "role": "origin", "reason": reason})
                st["origin"] = origin = None
        origin_date = parse_date(origin.get("date")) if origin else None
        kept = []
        for r in st["ledger"]:
            c = self._check_page(r)
            d = parse_date(r.get("date"))
            c["date_parsed"] = d is not None
            c["date_order"] = not (origin_date and d and (origin_date - d).days > 1)
            r["checks"] = c
            if not c["link_live"]:
                st["dropped"].append({**r, "reason": f"link not live ({c.get('link_error')})"})
            elif not c["quote_exact"]:
                st["dropped"].append({**r, "reason": "quote not found word-for-word on page"})
            elif not c["date_order"]:
                st["dropped"].append({**r, "reason": f"dated {r['date']}, before the origin ({origin['date']})"})
            elif origin and url_key(r["url"]) == url_key(origin["url"]):
                continue  # the origin itself is not a repeat
            else:
                kept.append(r)
        kept.sort(key=lambda r: (r.get("date") or "9999"))
        st["ledger"] = kept
        if origin:
            origin["checks"]["date_order"] = all(
                not parse_date(r.get("date")) or not origin_date or parse_date(r["date"]) >= origin_date
                for r in kept)

    # ================= 05 VERDICT =================
    async def step_verdict(self):
        self.stage("verdict", "running", "Gemini judge ruling on each step")
        await asyncio.gather(*(self.verdict_for(st) for st in self.statements))
        self.push_state()
        vs = ", ".join((s.get("verdict") or {}).get("verdict", "?").replace("_", " ") for s in self.statements)
        self.stage("verdict", "done", vs)

    async def verdict_for(self, st: dict):
        notes = (st.get("research") or {}).get("brief") or (st.get("origin") or {}).get("reasoning") or ""
        v = await agents.rule_verdict(st["text"], st.get("origin"), st["ledger"], self.tracer, notes)
        if not st.get("origin"):
            v.verdict = "no_original_source"
        by_id = {r.row_id: r for r in v.rows}
        for r in st["ledger"]:
            rr = by_id.get(r["id"])
            if rr:
                r["flag"] = rr.flag
                r["note"] = rr.note
                r["original_fragment"] = rr.original_fragment
                r["repeated_fragment"] = rr.repeated_fragment
        st["verdict"] = {"verdict": v.verdict, "headline": v.headline, "explanation": v.explanation,
                         "claim_vs_origin": v.claim_vs_origin}
