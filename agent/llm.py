"""Model access, token/cost accounting and MLflow tracing (brief §3, §8).

  gemini(name)          ADK model object for Gemini on Vertex, with retries on 429/5xx (pattern from Pulse)
  critic_json(...)      one JSON-mode call to a critic model via LiteLLM (Gemini 3.1 Pro / DeepSeek MaaS on Vertex),
                        usage recorded under that model's name
  Usage                 tokens per model + dollars from config/prices.yaml (null prices -> cost "n/a")
  span(...)             MLflow span to the Databricks experiment; a no-op if tracing is unavailable
"""
import contextlib
import json
import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from google.adk.models.google_llm import Gemini
from google.genai import types

import config

log = logging.getLogger("lakehouse.llm")
RETRY = types.HttpRetryOptions(attempts=6, initial_delay=2.0, max_delay=30.0, exp_base=2.0, jitter=1.0,
                               http_status_codes=[429, 500, 502, 503, 504])
PRICES: dict[str, dict] = yaml.safe_load((Path(config.ROOT) / "config" / "prices.yaml").read_text()) or {}


def gemini(name: str | None = None) -> Gemini:
    return Gemini(model=name or config.BUILDER_MODEL, retry_options=RETRY)


@dataclass
class Usage:
    tokens: dict[str, dict[str, int]] = field(default_factory=dict)   # model -> {"in": n, "out": n, "calls": n}
    llm_seconds: float = 0.0

    def add(self, model: str, tokens_in: int, tokens_out: int, seconds: float = 0.0) -> None:
        t = self.tokens.setdefault(model, {"in": 0, "out": 0, "calls": 0})
        t["in"] += int(tokens_in or 0)
        t["out"] += int(tokens_out or 0)
        t["calls"] += 1
        self.llm_seconds += seconds

    @property
    def total_tokens(self) -> int:
        return sum(t["in"] + t["out"] for t in self.tokens.values())

    def dollars(self) -> float | None:
        total = 0.0
        for model, t in self.tokens.items():
            p = PRICES.get(model) or {}
            if p.get("input") is None or p.get("output") is None:
                return None
            total += t["in"] / 1e6 * p["input"] + t["out"] / 1e6 * p["output"]
        return round(total, 4)

    @classmethod
    def priced(cls, usage: dict | None) -> dict | None:
        """A stored usage dict with `dollars` filled from today's config/prices.yaml when the run recorded none
        (runs made before the prices were filled in keep their token counts)."""
        if not usage or usage.get("dollars") is not None or not usage.get("tokens"):
            return usage
        return {**usage, "dollars": cls(tokens=usage["tokens"]).dollars()}

    def as_dict(self) -> dict:
        return {"tokens": self.tokens, "total_tokens": self.total_tokens, "dollars": self.dollars(),
                "llm_seconds": round(self.llm_seconds, 1)}


async def critic_json(prompt: str, usage: Usage, model: str | None = None, temperature: float = 0.2) -> dict[str, Any]:
    """One JSON-mode call to a critic model (default config.CRITIC_MODEL). Raises on an API error, and ValueError if
    the reply is not a JSON object."""
    import litellm
    litellm.suppress_debug_info = True
    model = model or config.CRITIC_MODEL
    t0 = time.monotonic()
    with span("critic_llm", "LLM", {"model": model, "prompt_chars": len(prompt)}) as s:
        out = await litellm.acompletion(
            model=model, vertex_location=config.CRITIC_LOCATION,
            vertex_project=os.environ.get("GOOGLE_CLOUD_PROJECT"), messages=[{"role": "user", "content": prompt}],
            response_format={"type": "json_object"}, temperature=temperature, timeout=180, num_retries=2)
        u = getattr(out, "usage", None)
        usage.add(model, getattr(u, "prompt_tokens", 0), getattr(u, "completion_tokens", 0),
                  time.monotonic() - t0)
        text = out.choices[0].message.content or ""
        if s:
            s.set_outputs({"text": text[:4000]})
    text = text.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("critic reply is not a JSON object")
    return data


# ----------------------------------------------------------------------------------------------------- tracing
_tracing: bool | None = None


def _init_tracing() -> bool:
    global _tracing
    if _tracing is None:
        try:
            import mlflow
            os.environ.setdefault("DATABRICKS_HOST", config.HOST)
            mlflow.set_tracking_uri("databricks")
            mlflow.set_experiment(config.MLFLOW_EXPERIMENT)
            _tracing = True
        except Exception as e:  # tracing must never break a run
            log.warning("MLflow tracing disabled: %s", e)
            _tracing = False
    return _tracing


@contextlib.contextmanager
def span(name: str, span_type: str = "UNKNOWN", inputs: dict | None = None):
    """MLflow span (nested under the current one). Yields the span, or None when tracing is off."""
    if not _init_tracing():
        yield None
        return
    import mlflow
    try:
        cm = mlflow.start_span(name=name, span_type=span_type)
        s = cm.__enter__()
    except Exception as e:
        log.warning("span %s not started: %s", name, e)
        yield None
        return
    try:
        if inputs:
            s.set_inputs(inputs)
        yield s
    except BaseException:
        cm.__exit__(*__import__("sys").exc_info())
        raise
    else:
        cm.__exit__(None, None, None)


def trace_url(trace_id: str | None) -> str | None:
    if not trace_id or not _init_tracing():
        return None
    try:
        import mlflow
        exp = mlflow.get_experiment_by_name(config.MLFLOW_EXPERIMENT)
        return f"{config.HOST}/ml/experiments/{exp.experiment_id}/traces?selectedTraceId={trace_id}"
    except Exception:
        return None
