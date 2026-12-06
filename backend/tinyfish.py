"""Thin async client for the TinyFish REST APIs (Search, Fetch, TinyResearch, TinySet)."""
from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any, AsyncIterator

import httpx

AGENT_BASE = "https://agent.tinyfish.ai"
SEARCH_BASE = "https://api.search.tinyfish.ai"
FETCH_BASE = "https://api.fetch.tinyfish.ai"


class TinyFishError(RuntimeError):
    pass


class TinyFish:
    def __init__(self, api_key: str | None = None, tracer=None):
        self.api_key = api_key or os.environ["TINYFISH_API_KEY"]
        self.tracer = tracer
        self.client = httpx.AsyncClient(
            headers={"X-API-Key": self.api_key, "Content-Type": "application/json"},
            timeout=httpx.Timeout(160.0, connect=20.0),
        )

    async def aclose(self):
        await self.client.aclose()

    async def _req(self, method: str, url: str, span: str, **kw) -> Any:
        t0 = time.time()
        payload = kw.get("json") or kw.get("params")
        err = None
        data: Any = None
        try:
            r = await self.client.request(method, url, **kw)
            if r.status_code >= 400:
                raise TinyFishError(f"{r.status_code} {r.text[:300]}")
            data = r.json() if r.content else {}
            return data
        except Exception as e:  # noqa: BLE001
            err = str(e)
            raise
        finally:
            if self.tracer:
                self.tracer.record(
                    kind="tool", name=span, input=payload, output=data, error=err,
                    ms=int((time.time() - t0) * 1000),
                )

    # ---------- TinySearch ----------
    async def search(self, query: str, domain_type: str = "web", **params) -> list[dict]:
        p = {"query": query[:1900], "language": "en", "domain_type": domain_type, **params}
        data = await self._req("GET", SEARCH_BASE, f"TinySearch ({domain_type})", params=p)
        return data.get("results", [])

    # ---------- TinyFetch ----------
    async def fetch(self, urls: list[str], links: bool = False, fmt: str = "markdown") -> tuple[list[dict], list[dict]]:
        results, errors = [], []
        for i in range(0, len(urls), 10):
            chunk = urls[i : i + 10]
            data = await self._req(
                "POST", FETCH_BASE, "TinyFetch",
                json={"urls": chunk, "format": fmt, "links": links, "per_url_timeout_ms": 45000},
            )
            results += data.get("results", []) or []
            errors += data.get("errors", []) or []
        return results, errors

    # ---------- TinyResearch ----------
    async def research_start(self, query: str, mode: str = "deep") -> str:
        data = await self._req(
            "POST", f"{AGENT_BASE}/v1/automation/run-research-async", "TinyResearch start",
            json={"query": query[:9900], "mode": mode},
        )
        if data.get("error"):
            raise TinyFishError(str(data["error"]))
        return data["research_run_id"]

    async def research_get(self, run_id: str) -> dict:
        t0 = time.time()
        r = await self.client.get(f"{AGENT_BASE}/v1/research-run/{run_id}")
        if r.status_code >= 400:
            raise TinyFishError(f"{r.status_code} {r.text[:300]}")
        data = r.json()
        if self.tracer and data.get("status") in ("COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"):
            self.tracer.record(kind="tool", name="TinyResearch result", input={"run_id": run_id},
                               output=data.get("deep_result") or data.get("error"),
                               ms=int((time.time() - t0) * 1000))
        return data

    async def research_cancel(self, run_id: str):
        try:
            await self.client.post(f"{AGENT_BASE}/v1/research-run/{run_id}/cancel")
        except Exception:  # noqa: BLE001
            pass

    # ---------- TinySet ----------
    async def dataset_create(self, spec: dict, target_rows: int = 10) -> dict:
        return await self._req(
            "POST", f"{AGENT_BASE}/v1/datasets", "TinySet create",
            json={"spec": spec, "target_rows": target_rows, "populate": True},
        )

    async def dataset_get(self, ds_id: str) -> dict:
        r = await self.client.get(f"{AGENT_BASE}/v1/datasets/{ds_id}")
        r.raise_for_status()
        return r.json()

    async def dataset_rows(self, ds_id: str) -> list[dict]:
        data = await self._req("GET", f"{AGENT_BASE}/v1/datasets/{ds_id}/rows", "TinySet rows",
                               params={"limit": 500})
        return data.get("rows", [])

    async def dataset_cancel(self, ds_id: str, run_id: str):
        try:
            await self.client.post(f"{AGENT_BASE}/v1/datasets/{ds_id}/runs/{run_id}/cancel")
        except Exception:  # noqa: BLE001
            pass

    async def dataset_events(self, ds_id: str, run_id: str) -> AsyncIterator[tuple[str, dict]]:
        url = f"{AGENT_BASE}/v1/datasets/{ds_id}/runs/{run_id}/events"
        async with self.client.stream("GET", url, timeout=httpx.Timeout(None, connect=20.0)) as r:
            if r.status_code >= 400:
                raise TinyFishError(f"events {r.status_code}")
            event, buf = "message", []
            async for line in r.aiter_lines():
                if line.startswith("event:"):
                    event = line[6:].strip()
                elif line.startswith("data:"):
                    buf.append(line[5:].strip())
                elif line == "":
                    if buf:
                        try:
                            yield event, json.loads("\n".join(buf))
                        except json.JSONDecodeError:
                            pass
                    event, buf = "message", []


async def gather_limited(coros, limit: int = 4):
    sem = asyncio.Semaphore(limit)

    async def run(c):
        async with sem:
            return await c

    return await asyncio.gather(*(run(c) for c in coros), return_exceptions=True)
