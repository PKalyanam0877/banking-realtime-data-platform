from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict

import yaml


ENV_VAR_PATTERN = re.compile(r"\$\{([^}]+)\}")


def _resolve_env(value: Any) -> Any:
    if isinstance(value, str):
        match = ENV_VAR_PATTERN.fullmatch(value.strip())
        if match:
            return os.getenv(match.group(1), "")
        return value
    if isinstance(value, list):
        return [_resolve_env(item) for item in value]
    if isinstance(value, dict):
        return {key: _resolve_env(val) for key, val in value.items()}
    return value


@dataclass(frozen=True)
class AppConfig:
    raw: Dict[str, Any]

    @property
    def app(self) -> Dict[str, Any]:
        return self.raw.get("app", {})

    @property
    def spark(self) -> Dict[str, Any]:
        return self.raw.get("spark", {})

    @property
    def quality(self) -> Dict[str, Any]:
        return self.raw.get("quality", {})

    @property
    def redshift(self) -> Dict[str, Any]:
        return self.raw.get("redshift", {})


def load_config(config_path: str | Path) -> AppConfig:
    with open(config_path, "r", encoding="utf-8") as handle:
        content = yaml.safe_load(handle) or {}
    return AppConfig(raw=_resolve_env(content))
