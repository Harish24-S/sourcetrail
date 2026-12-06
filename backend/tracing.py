"""Per-run tracer: records every model and tool call.

Spans always go to the UI (live trace panel). If LANGFUSE_PUBLIC_KEY / LANGFUSE_SECRET_KEY are set,
they are also sent to Langfuse as one trace per run.
"""
from __future__ import annotations

import json
import os
import time
from typing import Any, Callable


def _short(v: Any, n: int = 600) -> Any:
    if v is None:
        return None
    try:
        s = v if isinstance(v, str) else json.dumps(v, default=str, ensure_ascii=False)
    except Exception:  # noqa: BLE001
        s = str(v)
    return s if len(s) <= n else s[:n] + f"… (+{len(s) - n} chars)"


class Tracer:
    def __init__(self, run_id: str, claim: str, emit: Callable[[dict], None]):
        self.run_id = run_id
        self.emit = emit
        self.spans: list[dict] = []
        self.stage = "split"
        self.lf = None
        self.root = None
        if os.environ.get("LANGFUSE_PUBLIC_KEY") and os.environ.get("LANGFUSE_SECRET_KEY"):
            try:
                from langfuse import Langfuse

                self.lf = Langfuse(
                    public_key=os.environ["LANGFUSE_PUBLIC_KEY"],
                    secret_key=os.environ["LANGFUSE_SECRET_KEY"],
                    host=os.environ.get("LANGFUSE_HOST") or "https://cloud.langfuse.com",
                )
                self.root = self.lf.start_observation(name="sourcetrail", as_type="chain",
                                                      input={"claim": claim, "run_id": run_id})
            except Exception as e:  # noqa: BLE001
                print("Langfuse disabled:", e)
                self.lf = None

    def record(self, *, kind: str, name: str, input: Any = None, output: Any = None,
               error: str | None = None, ms: int = 0, model: str | None = None):
        span = {
            "id": len(self.spans) + 1,
            "stage": self.stage,
            "kind": kind,  # "model" | "tool" | "check"
            "name": name,
            "model": model,
            "ms": ms,
            "ok": error is None,
            "error": error,
            "input": _short(input),
            "output": _short(output),
            "t": time.time(),
        }
        self.spans.append(span)
        self.emit({"type": "trace", "span": span})
        if self.root is not None:
            try:
                obs = self.root.start_observation(
                    name=f"{self.stage}:{name}",
                    as_type="generation" if kind == "model" else "tool",
                    input=input, output=output if error is None else {"error": error},
                    model=model, level="ERROR" if error else None,
                    metadata={"stage": self.stage, "ms": ms},
                )
                obs.end()
            except Exception:  # noqa: BLE001
                pass

    def finish(self, output: Any = None):
        if self.root is not None:
            try:
                self.root.update(output=output)
                self.root.end()
                self.lf.flush()
            except Exception:  # noqa: BLE001
                pass

    @property
    def langfuse_url(self) -> str | None:
        if self.lf and self.root is not None:
            try:
                return self.lf.get_trace_url(trace_id=self.root.trace_id)
            except Exception:  # noqa: BLE001
                return None
        return None
