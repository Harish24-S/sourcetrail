"""Run the pipeline from the terminal: python cli.py "claim" [--fast]"""
import asyncio, json, sys
from pathlib import Path
from dotenv import load_dotenv
load_dotenv(Path(__file__).parent / ".env")
from backend.pipeline import Pipeline

def emit(ev):
    t = ev["type"]
    if t == "stage": print(f"[{ev['stage']:>7}] {ev['status']:<8} {ev['summary']}")
    elif t == "log": print(f"          · {ev.get('sid') or ''} {ev['msg']}")
    elif t == "trace": s = ev["span"]; print(f"          ⤷ {s['kind']}: {s['name']} {s['ms']}ms {'' if s['ok'] else 'ERR ' + str(s['error'])[:150]}")
    elif t == "error": print("ERROR", ev["msg"])

async def main():
    fast = "--fast" in sys.argv
    claim = " ".join(a for a in sys.argv[1:] if a != "--fast")
    res = await Pipeline("cli", claim, emit, deep_ledger=not fast, deep_trace=not fast).run()
    Path("runs").mkdir(exist_ok=True)
    Path("runs/cli_last.json").write_text(json.dumps(res, indent=1, default=str))
    for s in res["statements"]:
        print("\n==", s["text"]); print("verdict:", s["verdict"]); print("origin:", s["origin"] and {k: s["origin"].get(k) for k in ("url","date","wording")})
        for r in s["ledger"]: print("  -", r.get("date"), r.get("publisher"), r.get("flag"), "|", r["wording"][:120])
        for d in s["dropped"]: print("  x", d.get("publisher"), d["reason"])
asyncio.run(main())
