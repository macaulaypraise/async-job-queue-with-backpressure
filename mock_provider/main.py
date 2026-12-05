"""
Mock LLM provider: the reference upstream for the llm_call handler.

Stage 2 stub: only /healthz. Stage 8 adds a completion endpoint that sleeps
in proportion to the token count, enforces a tokens-per-minute bucket and
answers 429 with Retry-After when it is exceeded, plus a config endpoint to
change the cap during a demo.
"""

from fastapi import FastAPI

app = FastAPI(title="mock-llm-provider")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}
