"""FastAPI server: starts pipeline runs and streams their events to the UI over SSE."""
from __future__ import annotations

import asyncio
import json
import time
import uuid
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

import os  # noqa: E402

_missing = [k for k in ("GOOGLE_API_KEY", "TINYFISH_API_KEY") if not os.environ.get(k)]
if _missing:
    raise SystemExit(f"Missing {', '.join(_missing)}. Copy .env.example to .env and add your keys.")

from fastapi import FastAPI, HTTPException  # noqa: E402
from fastapi.responses import FileResponse, StreamingResponse  # noqa: E402
from fastapi.staticfiles import StaticFiles  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from .pipeline import Pipeline  # noqa: E402

RUNS_DIR = ROOT / "runs"
RUNS_DIR.mkdir(exist_ok=True)
app = FastAPI(title="SourceTrail")


class Run:
    def __init__(self, run_id: str, claim: str):
        self.id = run_id
        self.claim = claim
        self.events: list[dict] = []
        self.cond = asyncio.Condition()
        self.finished = False
        self.created = time.time()

    def emit(self, ev: dict):
        self.events.append(ev)
        asyncio.get_running_loop().create_task(self._notify())

    async def _notify(self):
        async with self.cond:
            self.cond.notify_all()


RUNS: dict[str, Run] = {}


class CheckRequest(BaseModel):
    claim: str
    deep_ledger: bool = True
    deep_trace: bool = True


@app.post("/api/check")
async def check(req: CheckRequest):
    claim = req.claim.strip()
    if len(claim) < 8:
        raise HTTPException(400, "Claim is too short")
    run = Run(uuid.uuid4().hex[:12], claim)
    RUNS[run.id] = run
    pipe = Pipeline(run.id, claim, run.emit, deep_ledger=req.deep_ledger, deep_trace=req.deep_trace)

    async def go():
        try:
            result = await pipe.run()
            (RUNS_DIR / f"{run.id}.json").write_text(json.dumps(
                {"claim": claim, "created": run.created, "result": result}, default=str, indent=1))
        except Exception as e:  # noqa: BLE001
            print("run failed:", repr(e))
        finally:
            run.finished = True
            await run._notify()

    asyncio.create_task(go())
    return {"run_id": run.id}


@app.get("/api/runs/{run_id}/stream")
async def stream(run_id: str):
    run = RUNS.get(run_id)
    if not run:
        saved = RUNS_DIR / f"{run_id}.json"
        if not saved.exists():
            raise HTTPException(404, "unknown run")
        data = json.loads(saved.read_text())

        async def replay():
            yield f"data: {json.dumps({'type': 'done', 'result': data['result']}, default=str)}\n\n"
        return StreamingResponse(replay(), media_type="text/event-stream")

    async def gen():
        i = 0
        while True:
            while i < len(run.events):
                yield f"data: {json.dumps(run.events[i], default=str)}\n\n"
                i += 1
            if run.finished and i >= len(run.events):
                break
            async with run.cond:
                try:
                    await asyncio.wait_for(run.cond.wait(), timeout=15)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/runs")
async def list_runs():
    items = []
    for f in sorted(RUNS_DIR.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)[:20]:
        try:
            d = json.loads(f.read_text())
            verdicts = [(s.get("verdict") or {}).get("verdict") for s in d["result"]["statements"]]
            items.append({"run_id": f.stem, "claim": d["claim"], "created": d.get("created"), "verdicts": verdicts})
        except Exception:  # noqa: BLE001
            continue
    return items


FRONT = ROOT / "frontend"
app.mount("/static", StaticFiles(directory=FRONT), name="static")


@app.get("/")
async def index():
    return FileResponse(FRONT / "index.html")
