"""Gateway configuration: models, their upstream deployments, and metering knobs, from a TOML file."""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from pathlib import Path

from .prices import Deployment, Model

if sys.version_info >= (3, 11):
    import tomllib
else:  # pragma: no cover
    import tomli as tomllib

MODES = ("reserve", "naive", "off")


@dataclass
class Config:
    models: dict[str, Model]
    mode: str = "reserve"
    redis_url: str = "redis://127.0.0.1:6379/0"
    database_url: str = "postgresql://127.0.0.1:5432/meterline"
    prefix: str = "ml:"               # Redis key prefix; one per isolated run
    prompt_margin: float = 0.10       # hold covers estimate * (1 + margin) + pad prompt tokens
    prompt_pad: int = 16
    hold_ttl_s: int = 600             # a hold older than this is released by the sweeper
    request_timeout_s: float = 300.0  # hard cap per request; must stay below hold_ttl_s
    idempotency_ttl_s: int = 86_400
    breaker_failures: int = 3         # consecutive failures that open a deployment's circuit
    breaker_cooldown_s: float = 10.0
    cache_dir: str | None = None      # record/replay upstream responses on disk (smoke tests, CI)
    cache_only: bool = False          # with cache_dir: never call a live upstream
    extra: dict = field(default_factory=dict)

    def __post_init__(self):
        if self.mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}, not {self.mode!r}")
        if self.request_timeout_s >= self.hold_ttl_s:
            raise ValueError("request_timeout_s must be below hold_ttl_s, or the sweeper can free a live hold")


def load(path: str | Path, **overrides) -> Config:
    """Read a TOML config. Environment variables METERLINE_<FIELD> and keyword overrides win."""
    raw = tomllib.loads(Path(path).read_text())
    deps = {name: Deployment(name=name, **d) for name, d in raw.get("deployments", {}).items()}
    models = {}
    for name, m in raw.get("models", {}).items():
        m = dict(m)
        models[name] = Model(name=name, deployments=tuple(deps[d] for d in m.pop("deployments")), **m)
    settings = dict(raw.get("gateway", {}))
    for key in Config.__dataclass_fields__:
        env = os.environ.get(f"METERLINE_{key.upper()}")
        if env is not None and key not in ("models", "extra"):
            settings[key] = _coerce(Config.__dataclass_fields__[key].type, env)
    settings.update({k: v for k, v in overrides.items() if v is not None})
    return Config(models=models, **settings)


def _coerce(typ: str, value: str):
    if "bool" in typ:
        return value.lower() in ("1", "true", "yes")
    if typ.startswith("int"):
        return int(value)
    if typ.startswith("float"):
        return float(value)
    return value
