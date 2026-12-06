# SourceTrail

**Got a claim? Find where it started.**

SourceTrail takes a claim, headline or quote and finds the pages that repeated it. It then follows their citations back to the original source. You see the exact wording at every step, with each change flagged:

| Flag | Meaning |
|---|---|
| **Faithful** | Same meaning, same figures, same attribution |
| **Rounded** | A number was approximated (47.3% → "nearly half") |
| **Changed** | Meaning, scope, figure, date or causality was altered |
| **Misquoted** | Words were put in someone's mouth or attributed to the wrong person |
| **Debunks it** | The page mentions the claim only to refute it |
| **No origin found** | No candidate source passed the proof-check |

## How it works

| # | Step | What runs |
|---|------|-----------|
| 01 | **Break down** | A Google ADK `LlmAgent` (Gemini) splits the claim into up to three checkable statements. |
| 02 | **Sweep** | **TinySet** builds a dataset of pages that repeat the claim (URL, publisher, date, exact wording, cited source). TinySearch and TinyFetch run in parallel, and Gemini pulls the verbatim sentence from each page. |
| 03 | **Backtrack** | **TinyResearch** (deep mode) starts right after step 01. At the same time, a citation walk follows each page's cited links hop by hop. Gemini then picks the earliest primary origin. |
| 04 | **Proof-check** | Plain Python, no AI. Checks that the quote is on the fetched page word for word, that the link is live and that the dates are in order. Rows that fail are dropped, with a reason. |
| 05 | **Rule** | A Gemini judge compares the claim and every repeat against the verified origin. |
| 06 | **Map** | Timeline UI listing the origin and then the repeats by date, with changed words highlighted. A live trace shows every model and tool call. These calls also go to Langfuse if it is configured. |

```
backend/
  main.py       FastAPI server + SSE event stream
  pipeline.py   the six-step orchestration
  agents.py     Gemini agents (Google ADK) with model fallback
  tinyfish.py   TinyFish client: Search, Fetch, TinyResearch, TinySet
  verify.py     plain-Python proof-checks
  tracing.py    per-run call trace (+ optional Langfuse)
frontend/       single-page UI (HTML/CSS/JS, dark theme)
cli.py          run a trail from the terminal
```

## Setup

Requires Python 3.11 or newer.

```bash
git clone <your-repo-url> sourcetrail && cd sourcetrail
cp .env.example .env        # then add GOOGLE_API_KEY and TINYFISH_API_KEY
./run.sh                    # installs into .venv on first run → http://localhost:8000
```

To run a trail from the terminal: `.venv/bin/python cli.py "claim text" [--fast]`. The `--fast` flag skips TinySet and TinyResearch.

## Keeping keys safe

- Keys live only in `.env`, which is git-ignored. `.env.example` holds placeholders.
- Saved trails (`runs/`) are git-ignored too.
- The server binds to `127.0.0.1` and refuses to start without keys.
- Turn on the pre-commit secret scan once per clone. It blocks commits that contain `.env` files or anything that looks like a Google, TinyFish or Langfuse key:
  ```bash
  ln -sf ../../scripts/check-secrets.sh .git/hooks/pre-commit
  ```

## Notes

- A full deep trail (TinySet + TinyResearch) takes about 3–7 minutes. With both turned off in the UI, it takes about 1 minute. The time budgets are `TINYSET_TIMEOUT` and `TINYRESEARCH_TIMEOUT`.
- Defaults suit a free-tier Gemini key. Flash-Lite models go first because they have the highest free limits. Calls are spaced to stay under `GEMINI_RPM` requests per minute per model. A per-minute 429 is waited out. A per-day 429 moves on to the next model in `GEMINI_MODELS`.
- Finished trails can be replayed at `/?run=<id>`.
