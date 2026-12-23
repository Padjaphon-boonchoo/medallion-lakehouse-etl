"""Runtime configuration for medallion-lakehouse-etl."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# Works for editable/dev installs. In a non-editable install (e.g. Docker) this resolves inside
# site-packages, so set LAKEHOUSE_DIR explicitly there.
PACKAGE_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_LAKEHOUSE_DIR = PACKAGE_ROOT / "data" / "lakehouse"


@dataclass(frozen=True)
class Settings:
    """Lakehouse paths and optional Gemini API settings."""

    lakehouse_dir: Path = DEFAULT_LAKEHOUSE_DIR
    gemini_api_key: str | None = None
    gemini_model: str = "gemini-2.5-flash"
    api_token: str | None = None

    @property
    def bronze_dir(self) -> Path:
        return self.lakehouse_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.lakehouse_dir / "silver"

    @property
    def quarantine_dir(self) -> Path:
        return self.lakehouse_dir / "quarantine"

    @property
    def gold_dir(self) -> Path:
        return self.lakehouse_dir / "gold"

    @property
    def warehouse_db(self) -> Path:
        return self.lakehouse_dir / "warehouse.duckdb"

    @classmethod
    def from_env(
        cls,
        *,
        lakehouse_dir_override: Path | None = None,
        api_key_override: str | None = None,
    ) -> Settings:
        """Build Settings from environment variables with optional overrides."""
        raw_dir = os.getenv("LAKEHOUSE_DIR")
        base_dir = lakehouse_dir_override or (Path(raw_dir) if raw_dir else DEFAULT_LAKEHOUSE_DIR)
        api_key = (api_key_override or os.getenv("GEMINI_API_KEY") or "").strip() or None
        model = os.getenv("LAKEHOUSE_GEMINI_MODEL", "gemini-2.5-flash").strip() or "gemini-2.5-flash"
        api_token = (os.getenv("LAKEHOUSE_API_TOKEN") or "").strip() or None
        return cls(
            lakehouse_dir=base_dir,
            gemini_api_key=api_key,
            gemini_model=model,
            api_token=api_token,
        )
