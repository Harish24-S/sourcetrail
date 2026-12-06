"""Gemini agents built with Google ADK. Each agent returns a typed (pydantic) result."""
from __future__ import annotations

import asyncio
import json
import os
import re
import time
import uuid
from typing import Literal, Optional, Type, TypeVar

from google.adk.agents import LlmAgent
from google.adk.runners import InMemoryRunner
from google.genai import types
from pydantic import BaseModel, Field

T = TypeVar("T", bound=BaseModel)
# Free-tier friendly defaults: Flash-Lite models first (higher free limits), bigger Flash models as fallback.
MODELS = [m.strip() for m in os.environ.get(
    "GEMINI_MODELS",
    os.environ.get("GEMINI_MODEL", "gemini-3.5-flash-lite")
    + ",gemini-3.1-flash-lite,gemini-3.7-flash,gemini-3.8-flash,gemini-3.5-flash",
).split(",") if m.strip()]
MODELS = list(dict.fromkeys(MODELS))
MODEL = MODELS[0]
# Requests per minute we allow ourselves per model (keep under the free-tier RPM limit).
RPM = max(1, int(os.environ.get("GEMINI_RPM", "8")))
_exhausted: dict[str, float] = {}   # model -> time it hit its DAILY quota
_last_call: dict[str, float] = {}   # model -> time of last request start
_locks: dict[str, asyncio.Lock] = {}


class ModelsExhausted(RuntimeError):
    pass


def _available_models() -> list[str]:
    now = time.time()
    return [m for m in MODELS if now - _exhausted.get(m, 0) > 3600]


async def _pace(model: str):
    """Space requests so a model never gets more than RPM calls per minute."""
    lock = _locks.setdefault(model, asyncio.Lock())
    async with lock:
        gap = 60.0 / RPM - (time.time() - _last_call.get(model, 0))
        if gap > 0:
            await asyncio.sleep(gap)
        _last_call[model] = time.time()


def _retry_delay(err: str) -> float | None:
    m = re.search(r"retry in ([\d.]+)s", err) or re.search(r"retryDelay'?:\s*'(\d+)s", err)
    return float(m.group(1)) if m else None


async def _call(model: str, name: str, instruction: str, prompt: str, schema, thinking: str | None) -> str | None:
    await _pace(model)
    cfg = types.GenerateContentConfig(temperature=0.1)
    if thinking:
        cfg.thinking_config = types.ThinkingConfig(thinking_level=thinking)
    agent = LlmAgent(name=name, model=model, instruction=instruction, output_schema=schema,
                     output_key="result", generate_content_config=cfg)
    runner = InMemoryRunner(agent=agent, app_name="sourcetrail")
    session = await runner.session_service.create_session(app_name="sourcetrail", user_id="rc")
    text = None
    async for ev in runner.run_async(user_id="rc", session_id=session.id,
                                     new_message=types.Content(role="user", parts=[types.Part(text=prompt)])):
        if ev.is_final_response() and ev.content and ev.content.parts:
            text = "".join(p.text or "" for p in ev.content.parts)
    return text


async def run_agent(name: str, instruction: str, prompt: str, schema: Type[T], tracer=None,
                    thinking: str = "low") -> T:
    """Run a single-turn ADK LlmAgent with a structured output schema, pacing and falling back across models."""
    t0 = time.time()
    text, err, used = None, None, None
    try:
        for model in _available_models():
            used = model
            think = thinking if "lite" not in model else None
            for attempt in range(3):
                try:
                    text = await _call(model, name, instruction, prompt, schema, think)
                    if text:
                        result = schema.model_validate_json(_strip_fence(text))
                        err = None
                        return result
                    err = "empty model response"
                except Exception as e:  # noqa: BLE001
                    err = str(e)
                    low = err.lower()
                    if "resource_exhausted" in low or "429" in err[:200]:
                        delay = _retry_delay(err)
                        per_day = "perday" in low.replace("_", "").replace(" ", "")
                        if not per_day and delay is not None and delay <= 70 and attempt < 2:
                            await asyncio.sleep(delay + 1)   # per-minute limit: wait it out, same model
                            continue
                        if per_day or (delay or 0) > 70:
                            _exhausted[model] = time.time()
                        break
                    if "thinking" in low and think:
                        think = None
                        continue
                    if any(k in low for k in ("503", "unavailable", "404", "not_found", "overloaded")):
                        break
                    if attempt >= 1:
                        break
        raise ModelsExhausted(
            "All Gemini models failed or are out of quota on the free tier. "
            f"Last error: {(err or '')[:200]}")
    except Exception as e:  # noqa: BLE001
        err = str(e)
        raise
    finally:
        if tracer:
            tracer.record(kind="model", name=f"ADK agent · {name}", model=used,
                          input=prompt, output=text, error=err, ms=int((time.time() - t0) * 1000))


def _strip_fence(s: str) -> str:
    s = s.strip()
    if s.startswith("```"):
        s = s.split("\n", 1)[1] if "\n" in s else s
        s = s.rsplit("```", 1)[0]
    return s


# ---------------- Step 1: Split ----------------
class Statement(BaseModel):
    id: str = Field(description="s1, s2, …")
    text: str = Field(description="One atomic, checkable statement, self-contained")
    search_query: str = Field(description="A web search query (≤12 words) that would find pages repeating this statement")
    figures: list[str] = Field(default_factory=list, description="Numbers, percentages, dates or amounts in the statement")
    attributed_to: Optional[str] = Field(default=None, description="Person/organisation the statement is attributed to, if any")


class SplitResult(BaseModel):
    claim_summary: str
    statements: list[Statement]


SPLIT_INSTRUCTION = """You are the Splitter in a fact-tracing pipeline.
Split the user's claim into at most 3 atomic, independently checkable statements (fewer is better;
1 is fine for a simple claim). Keep each statement faithful to the user's wording, including exact
numbers and attributions. Ignore opinions or rhetoric that cannot be traced to a source.
For each statement write a search query that would surface news/web articles repeating it."""


async def split_claim(claim: str, tracer=None) -> SplitResult:
    res = await run_agent("splitter", SPLIT_INSTRUCTION, f"CLAIM:\n{claim}", SplitResult, tracer)
    for i, s in enumerate(res.statements[:3], 1):
        s.id = f"s{i}"
    res.statements = res.statements[:3]
    return res


# ---------------- Step 2: Ledger extraction ----------------
class PageExtract(BaseModel):
    page_index: int
    repeats_claim: bool = Field(description="True only if the page states or reports the statement (or a variant of it)")
    stance: Literal["repeats", "debunks", "reports"] = Field(default="repeats", description="repeats = presents it as true; debunks = refutes it; reports = neutral reporting")
    publisher: str = ""
    published_date: Optional[str] = Field(default=None, description="YYYY-MM-DD if known")
    exact_wording: str = Field(default="", description="The sentence from the page, copied VERBATIM character for character, that states the claim")
    cited_source: Optional[str] = Field(default=None, description="Who/what the page attributes the claim to (name of study, outlet, person)")
    cited_url: Optional[str] = Field(default=None, description="The URL from the page's LINKS list it cites for the claim, if any. Must be copied from the list.")


class LedgerExtract(BaseModel):
    pages: list[PageExtract]


LEDGER_INSTRUCTION = """You build a repeat ledger for a claim. You are given a STATEMENT and several web PAGES
(each with metadata, an excerpt and a list of outbound LINKS). For every page decide whether it repeats
or reports the statement (including altered versions: different numbers, attribution, wording).
If it does, copy the exact sentence VERBATIM from the excerpt (do not fix typos, do not paraphrase,
do not merge sentences, drop markdown symbols like ** or [](...) but keep the words). Identify the
source the page attributes the claim to, and if one of its LINKS points to that source, return it as
cited_url (copied exactly from the list). Use the page metadata for publisher/date when available."""


async def extract_ledger(statement: str, pages: list[dict], tracer=None) -> LedgerExtract:
    blocks = []
    for i, p in enumerate(pages):
        links = "\n".join(p.get("links_short", [])[:40])
        blocks.append(
            f"### PAGE {i}\nURL: {p['url']}\nTITLE: {p.get('title')}\nSITE: {p.get('site')}\n"
            f"DATE (metadata): {p.get('date')}\nEXCERPT:\n{p['excerpt']}\nLINKS:\n{links}\n"
        )
    prompt = f"STATEMENT: {statement}\n\n" + "\n".join(blocks)
    return await run_agent("ledger_builder", LEDGER_INSTRUCTION, prompt, LedgerExtract, tracer)


# ---------------- Step 3: Trace ----------------
class HopJudgement(BaseModel):
    contains_claim: bool
    is_primary: bool = Field(description="True if this page is the original/primary source (the study, dataset, official release, speech transcript, or the person's own words) rather than a report about it")
    exact_wording: str = Field(default="", description="VERBATIM sentence from the excerpt that states the claim")
    publisher: str = ""
    published_date: Optional[str] = None
    next_url: Optional[str] = Field(default=None, description="If not primary: the URL from LINKS it cites for the claim, copied exactly")


HOP_INSTRUCTION = """You follow a citation chain back to the original source of a claim. Given a STATEMENT and a
PAGE (excerpt + outbound LINKS), say whether the page contains the claim, whether it is the primary
source, copy the claim sentence verbatim, and if it is not primary, which link it cites for it."""


async def judge_hop(statement: str, page: dict, tracer=None) -> HopJudgement:
    links = "\n".join(page.get("links_short", [])[:60])
    prompt = (f"STATEMENT: {statement}\n\nURL: {page['url']}\nTITLE: {page.get('title')}\n"
              f"DATE (metadata): {page.get('date')}\nEXCERPT:\n{page['excerpt']}\nLINKS:\n{links}")
    return await run_agent("citation_follower", HOP_INSTRUCTION, prompt, HopJudgement, tracer, thinking="minimal")


class OriginPick(BaseModel):
    found: bool = Field(description="False if no candidate is credibly the original source")
    origin_url: Optional[str] = None
    publisher: Optional[str] = None
    published_date: Optional[str] = None
    original_wording: Optional[str] = Field(default=None, description="The original statement as worded in the origin, verbatim if available")
    reasoning: str = ""


ORIGIN_INSTRUCTION = """You pick the earliest, most primary source of a claim. You get the STATEMENT, a research BRIEF
from a deep-research agent (with citations) and CANDIDATE pages found by following citations. Choose the single
best origin URL (prefer primary documents: the study, report, official data, transcript; prefer earlier dates).
Only choose a URL that appears in the brief citations or candidates. If nothing credible is original, found=false."""


async def pick_origin(statement: str, brief: str, citations: list[str], candidates: list[dict], tracer=None) -> OriginPick:
    cands = json.dumps(candidates, ensure_ascii=False, default=str)[:12000]
    prompt = (f"STATEMENT: {statement}\n\nBRIEF:\n{brief[:12000] or '(no brief available)'}\n\n"
              f"BRIEF CITATIONS:\n" + "\n".join(citations[:40]) + f"\n\nCANDIDATES:\n{cands}")
    return await run_agent("origin_picker", ORIGIN_INSTRUCTION, prompt, OriginPick, tracer)


class Wording(BaseModel):
    exact_wording: str = Field(default="", description="VERBATIM sentence from the excerpt; empty if absent")
    published_date: Optional[str] = None
    publisher: Optional[str] = None


async def extract_wording(statement: str, page: dict, tracer=None) -> Wording:
    prompt = (f"STATEMENT: {statement}\n\nURL: {page['url']}\nDATE (metadata): {page.get('date')}\n"
              f"EXCERPT:\n{page['excerpt']}")
    return await run_agent(
        "quote_extractor",
        "Copy, verbatim, the sentence in the excerpt that states (or is the origin of) the statement; prefer the sentence carrying the specific figures, dates or attribution. "
        "Do not paraphrase. Also give publisher and date if visible.",
        prompt, Wording, tracer, thinking="minimal")


# ---------------- Step 5: Verdict ----------------
Flag = Literal["matches", "rounded", "changed", "misquoted", "debunks"]


class RowRuling(BaseModel):
    row_id: str
    flag: Flag
    note: str = Field(description="One short sentence: what differs from the original (or 'Faithful to the original')")
    original_fragment: str = Field(default="", description="The part of the original wording that this concerns")
    repeated_fragment: str = Field(default="", description="The corresponding part of the repeat's wording")


class VerdictResult(BaseModel):
    verdict: Literal["matches", "rounded", "changed", "misquoted", "no_original_source"]
    headline: str = Field(description="≤ 14 words, plain language")
    explanation: str = Field(description="2-4 sentences explaining how the claim drifted from the origin")
    claim_vs_origin: str = Field(description="How the user's statement compares to the original wording")
    rows: list[RowRuling]


VERDICT_INSTRUCTION = """You are the judge. Compare the user's STATEMENT and each REPEAT against the ORIGINAL wording.
Definitions:
- matches: same meaning and same figures/attribution.
- rounded: a number was rounded or approximated (e.g. 47.3% -> "nearly half", 9.8 -> 10).
- changed: meaning, scope, figure, date, subject or causality was altered beyond rounding.
- misquoted: words put in someone's mouth, or attributed to the wrong person/organisation, or a quote altered.
- debunks: (rows only) the page mentions the claim only to refute or fact-check it, rather than repeating it as true.
- no_original_source: only for the overall verdict when no verified original exists.
The overall verdict describes the user's STATEMENT vs the ORIGINAL. Give one ruling per repeat row."""


async def rule_verdict(statement: str, origin: dict | None, rows: list[dict], tracer=None,
                       research_notes: str = "") -> VerdictResult:
    origin_txt = (json.dumps({k: origin.get(k) for k in ("url", "publisher", "date", "wording")}, ensure_ascii=False)
                  if origin else "NONE — no verified original source was found.")
    rows_txt = json.dumps([{"row_id": r["id"], "publisher": r.get("publisher"), "date": r.get("date"),
                            "wording": r.get("wording"), "stance": r.get("stance")} for r in rows], ensure_ascii=False)
    prompt = f"STATEMENT: {statement}\n\nORIGINAL:\n{origin_txt}\n\nREPEATS:\n{rows_txt}"
    if research_notes:
        prompt += ("\n\nRESEARCH NOTES (context from a deep-research agent; use it to understand where figures came from, "
                   "but rule on the verified ORIGINAL wording):\n" + research_notes[:6000])
    instr = VERDICT_INSTRUCTION
    if not origin:
        instr += "\nThere is NO verified original: overall verdict MUST be no_original_source; rule rows vs the statement."
    return await run_agent("judge", instr, prompt, VerdictResult, tracer)


def new_id() -> str:
    return uuid.uuid4().hex[:10]
