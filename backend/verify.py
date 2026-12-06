"""Step 4 — plain-Python verification. No models here: quotes, links and dates are checked mechanically."""
from __future__ import annotations

import difflib
import re
from datetime import datetime, timezone
from urllib.parse import urlparse

_MD_LINK = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")
_URL = re.compile(r"https?://\S+")
_WS = re.compile(r"\s+")
_TRANS = str.maketrans({
    "“": '"', "”": '"', "„": '"', "‘": "'", "’": "'", "′": "'",
    "–": "-", "—": "-", "−": "-", " ": " ", " ": " ", " ": " ",
    "…": "...",
})
STOP = set("""a an the of to in on for and or but is are was were be been by with as at from that this
it its their they them he she his her we our you your i not no do does did than then so such into about
over under only just more most less very can could would should will may might has have had""".split())


def clean(text: str) -> str:
    """Strip markdown + unify typography, keep words and punctuation."""
    if not text:
        return ""
    t = _MD_LINK.sub(r"\1", text)
    t = _URL.sub(" ", t)
    t = t.translate(_TRANS)
    t = re.sub(r"[*_`#>|]+", " ", t)
    t = re.sub(r"\[\d+\]", " ", t)  # wiki-style footnote markers
    return _WS.sub(" ", t).strip()


def norm(text: str) -> str:
    return clean(text).lower()


def alnum(text: str) -> str:
    return _WS.sub(" ", re.sub(r"[^a-z0-9%$.]+", " ", norm(text))).strip()


def quote_exists(quote: str, page_text: str) -> bool:
    """Word-for-word check, tolerant only of markdown/typographic noise."""
    q = norm(quote).strip(" .\"'")
    if len(q) < 12:
        return False
    t = norm(page_text)
    if q in t:
        return True
    qa, ta = alnum(q).strip(" ."), alnum(t)
    return len(qa) >= 12 and qa in ta


def sentences(page_text: str) -> list[str]:
    t = clean(page_text)
    parts = re.split(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(])|\n+", t)
    return [p.strip() for p in parts if 20 <= len(p.strip()) <= 600]


def snap_to_page(quote: str, page_text: str, min_ratio: float = 0.88) -> str | None:
    """If a model slightly mis-copied a quote, find the actual sentence on the page."""
    qn = norm(quote)
    qwords = keywords(quote)
    best, best_r = None, 0.0
    for s in sentences(page_text):
        sn = s.lower()
        if qwords and not any(w in sn for w in qwords):
            continue
        r = difflib.SequenceMatcher(None, qn, sn).ratio()
        if r > best_r:
            best, best_r = s, r
    return best if best_r >= min_ratio else None


def keywords(text: str) -> list[str]:
    words = re.findall(r"[a-z0-9%]+", (text or "").lower())
    return [w for w in words if w not in STOP and len(w) > 2]


def excerpt(page_text: str, statement: str, limit: int = 5000) -> str:
    """Pick the paragraphs most relevant to the statement (in original order)."""
    text = page_text or ""
    if len(text) <= limit:
        return text
    kws = set(keywords(statement))
    paras = [p for p in re.split(r"\n\s*\n", text) if p.strip()]
    scored = []
    for i, p in enumerate(paras):
        pl = p.lower()
        score = sum(1 for k in kws if k in pl) + (2 if re.search(r"\d", p) and kws & set(keywords(p)) else 0)
        scored.append((score, i, p))
    head = text[:500]
    chosen, used = [], len(head)
    for score, i, p in sorted(scored, key=lambda x: (-x[0], x[1])):
        if score == 0 or used + len(p) > limit:
            continue
        chosen.append((i, p[:1500]))
        used += min(len(p), 1500)
    return head + "\n…\n" + "\n\n".join(p for _, p in sorted(chosen))


_DATE_FORMATS = ["%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S", "%b %d, %Y", "%B %d, %Y",
                 "%d %b %Y", "%d %B %Y", "%Y/%m/%d", "%m/%d/%Y", "%Y-%m", "%B %Y", "%b %Y", "%Y"]


def parse_date(s: str | None) -> datetime | None:
    if not s:
        return None
    s = str(s).strip()
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return d.replace(tzinfo=None)
    except ValueError:
        pass
    for cand in (s, s[:10], s.split("T")[0]):
        for f in _DATE_FORMATS:
            try:
                return datetime.strptime(cand.strip(), f)
            except ValueError:
                continue
    m = re.search(r"\b(1[6-9]\d\d|20\d\d)\b", s)
    return datetime(int(m.group(1)), 1, 1) if m else None


def iso(d: datetime | None) -> str | None:
    return d.strftime("%Y-%m-%d") if d else None


def url_key(u: str) -> str:
    p = urlparse(u or "")
    host = (p.netloc or "").lower().removeprefix("www.")
    return host + p.path.rstrip("/")


def short_links(links: list[str] | None, page_url: str) -> list[str]:
    """Filter a page's outbound links to plausible citations (drop nav/social/anchors)."""
    if not links:
        return []
    host = urlparse(page_url).netloc.lower().removeprefix("www.")
    junk = ("facebook.com", "twitter.com", "x.com/intent", "linkedin.com/share", "pinterest.",
            "whatsapp", "mailto:", "/tag/", "/category/", "/author/", "javascript:", "/login",
            "/subscribe", "/privacy", "/terms", "Special:", "/wiki/Help:", "/wiki/Wikipedia:",
            "/wiki/Portal:", "/wiki/Category:", "/wiki/File:", "/wiki/Talk:")
    ext, internal, seen = [], [], set()
    for l in links:
        if not isinstance(l, str) or not l.startswith("http") or "#" in l.split("/")[-1][:1]:
            continue
        if any(j in l for j in junk):
            continue
        k = url_key(l)
        if k in seen or k == url_key(page_url):
            continue
        seen.add(k)
        (internal if urlparse(l).netloc.lower().removeprefix("www.") == host else ext).append(l)
    return ext[:50] + internal[:15]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
