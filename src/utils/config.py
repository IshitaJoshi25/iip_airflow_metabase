"""Central configuration.

Settings are layered (later wins):
  1. config/iip_config.yaml          - documented defaults
  2. environment variables (.env)    - deployment-specific values and secrets
  3. Airflow dag_run.conf overrides  - per-run choices (see ``apply_run_overrides``)
"""
from __future__ import annotations

import copy
import os
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Mapping

import yaml

PROJECT_ROOT = Path(os.getenv("IIP_PROJECT_ROOT") or Path(__file__).resolve().parents[2])
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "iip_config.yaml"

VALID_MODES = ("incremental", "backfill", "explicit")


def _env(name: str, default: Any = None) -> Any:
    value = os.getenv(name)
    return default if value is None or value.strip() == "" else value.strip()


def _to_bool(value: Any) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


def _to_list(value: Any, cast=str) -> list:
    """Accept a list, or a comma-separated string, and return a list of ``cast`` values."""
    if value is None or value == "":
        return []
    if isinstance(value, (list, tuple)):
        return [cast(v) for v in value]
    return [cast(v.strip()) for v in str(value).split(",") if v.strip()]


@dataclass(frozen=True)
class ApiSettings:
    base_url: str
    data_endpoint: str
    base_year_endpoint: str
    page_limit: int
    timeout_seconds: int
    max_retries: int
    backoff_seconds: float
    request_delay_seconds: float
    use_mock: bool = False
    bearer_token: str | None = None

    @property
    def data_url(self) -> str:
        return self.base_url.rstrip("/") + self.data_endpoint

    @property
    def base_year_url(self) -> str:
        return self.base_url.rstrip("/") + self.base_year_endpoint


@dataclass(frozen=True)
class IngestionSettings:
    frequencies: tuple[str, ...]
    monthly_mode: str
    monthly_lookback_months: int
    monthly_backfill_start_year: int
    monthly_years: tuple[int, ...]
    monthly_months: tuple[int, ...]
    annual_mode: str
    annual_lookback_years: int
    annual_backfill_start_fy: str
    annual_financial_years: tuple[str, ...]
    base_years: tuple[str, ...]
    skip_unchanged: bool


@dataclass(frozen=True)
class MinioSettings:
    endpoint: str
    access_key: str
    secret_key: str
    secure: bool
    bucket: str
    raw_prefix: str
    staging_prefix: str
    reference_prefix: str


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    database: str
    user: str
    password: str


@dataclass(frozen=True)
class QualitySettings:
    max_rejected_ratio: float
    record_count_drop_threshold_pct: float
    valid_frequencies: tuple[str, ...]
    valid_index_types: tuple[str, ...]
    fallback_base_years: tuple[str, ...]
    base_year_ranges: dict


@dataclass(frozen=True)
class Settings:
    api: ApiSettings
    ingestion: IngestionSettings
    minio: MinioSettings
    postgres: PostgresSettings
    quality: QualitySettings
    source_system: str
    transformation_version: str
    sector_groups: dict = field(default_factory=dict)


def _read_yaml(path: Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def load_settings(config_path: str | Path | None = None) -> Settings:
    path = Path(config_path or _env("IIP_CONFIG_PATH") or DEFAULT_CONFIG_PATH)
    cfg = _read_yaml(path)
    api_c, ing_c, st_c, q_c = cfg["api"], cfg["ingestion"], cfg["storage"], cfg["quality"]
    use_mock = _to_bool(_env("IIP_USE_MOCK", "false"))

    api = ApiSettings(
        base_url=_env("IIP_API_BASE_URL", api_c["base_url"]),
        data_endpoint=api_c["data_endpoint"],
        base_year_endpoint=api_c["base_year_endpoint"],
        page_limit=min(int(_env("IIP_PAGE_LIMIT", api_c["page_limit"])), 200),
        timeout_seconds=int(_env("IIP_API_TIMEOUT_SECONDS", api_c["timeout_seconds"])),
        max_retries=int(_env("IIP_API_MAX_RETRIES", api_c["max_retries"])),
        backoff_seconds=float(_env("IIP_API_BACKOFF_SECONDS", api_c["backoff_seconds"])),
        request_delay_seconds=float(_env("IIP_REQUEST_DELAY_SECONDS", api_c["request_delay_seconds"])),
        use_mock=use_mock,
        bearer_token=_env("IIP_API_TOKEN"),
    )

    m, a = ing_c["monthly"], ing_c["annual"]
    ingestion = IngestionSettings(
        frequencies=tuple(_to_list(_env("IIP_FREQUENCIES", ing_c["frequencies"]))),
        monthly_mode=_env("IIP_MONTHLY_MODE", m["mode"]),
        monthly_lookback_months=int(_env("IIP_MONTHLY_LOOKBACK_MONTHS", m["lookback_months"])),
        monthly_backfill_start_year=int(_env("IIP_MONTHLY_BACKFILL_START_YEAR", m["backfill_start_year"])),
        monthly_years=tuple(_to_list(_env("IIP_MONTHLY_YEARS", m["years"]), int)),
        monthly_months=tuple(_to_list(_env("IIP_MONTHLY_MONTHS", m["months"]), int)),
        annual_mode=_env("IIP_ANNUAL_MODE", a["mode"]),
        annual_lookback_years=int(_env("IIP_ANNUAL_LOOKBACK_YEARS", a["lookback_years"])),
        annual_backfill_start_fy=str(_env("IIP_ANNUAL_BACKFILL_START_FY", a["backfill_start_fy"])),
        annual_financial_years=tuple(_to_list(_env("IIP_ANNUAL_FINANCIAL_YEARS", a["financial_years"]))),
        base_years=tuple(_to_list(_env("IIP_BASE_YEARS", ing_c["base_years"]))),
        skip_unchanged=_to_bool(_env("IIP_SKIP_UNCHANGED", ing_c["skip_unchanged"])),
    )

    minio = MinioSettings(
        endpoint=_env("MINIO_ENDPOINT", "localhost:9000"),
        access_key=_env("MINIO_ACCESS_KEY", _env("MINIO_ROOT_USER", "")),
        secret_key=_env("MINIO_SECRET_KEY", _env("MINIO_ROOT_PASSWORD", "")),
        secure=_to_bool(_env("MINIO_SECURE", "false")),
        bucket=_env("MINIO_BUCKET", st_c["bucket"]),
        raw_prefix=st_c["mock_raw_prefix"] if use_mock else st_c["raw_prefix"],
        staging_prefix=st_c["staging_prefix"],
        reference_prefix=st_c["reference_prefix"],
    )

    postgres = PostgresSettings(
        host=_env("WAREHOUSE_HOST", "localhost"),
        port=int(_env("WAREHOUSE_PORT", _env("WAREHOUSE_HOST_PORT", 5433))),
        database=_env("WAREHOUSE_DB", "iip_warehouse"),
        user=_env("WAREHOUSE_USER", "iip_user"),
        password=_env("WAREHOUSE_PASSWORD", ""),
    )

    quality = QualitySettings(
        max_rejected_ratio=float(q_c["max_rejected_ratio"]),
        record_count_drop_threshold_pct=float(q_c["record_count_drop_threshold_pct"]),
        valid_frequencies=tuple(q_c["valid_frequencies"]),
        valid_index_types=tuple(q_c["valid_index_types"]),
        fallback_base_years=tuple(q_c["fallback_base_years"]),
        base_year_ranges=copy.deepcopy(q_c["base_year_ranges"]),
    )

    settings = Settings(
        api=api,
        ingestion=ingestion,
        minio=minio,
        postgres=postgres,
        quality=quality,
        source_system=cfg["source"]["mock_system_name"] if use_mock else cfg["source"]["system_name"],
        transformation_version=str(cfg["transformation"]["version"]),
        sector_groups=dict(cfg["transformation"]["sector_groups"]),
    )
    validate_settings(settings)
    return settings


def apply_run_overrides(settings: Settings, conf: Mapping[str, Any] | None) -> Settings:
    """Apply per-run overrides passed with "Trigger DAG w/ config", e.g.
    ``{"monthly_mode": "backfill", "annual_mode": "backfill"}`` or
    ``{"monthly_mode": "explicit", "monthly_years": [2024], "monthly_months": [4, 5]}``.
    """
    if not conf:
        return settings
    ing = settings.ingestion
    mapping = {
        "frequencies": ("frequencies", lambda v: tuple(_to_list(v))),
        "monthly_mode": ("monthly_mode", str),
        "monthly_lookback_months": ("monthly_lookback_months", int),
        "monthly_years": ("monthly_years", lambda v: tuple(_to_list(v, int))),
        "monthly_months": ("monthly_months", lambda v: tuple(_to_list(v, int))),
        "annual_mode": ("annual_mode", str),
        "annual_lookback_years": ("annual_lookback_years", int),
        "annual_financial_years": ("annual_financial_years", lambda v: tuple(_to_list(v))),
        "base_years": ("base_years", lambda v: tuple(_to_list(v))),
        "skip_unchanged": ("skip_unchanged", _to_bool),
    }
    changes = {}
    for key, value in conf.items():
        if key in mapping:
            attr, cast = mapping[key]
            changes[attr] = cast(value)
    if not changes:
        return settings
    new = replace(settings, ingestion=replace(ing, **changes))
    validate_settings(new)
    return new


def validate_settings(settings: Settings) -> None:
    """Fail fast on configuration mistakes instead of failing half-way through a run."""
    errors = []
    ing = settings.ingestion
    for freq in ing.frequencies:
        if freq not in settings.quality.valid_frequencies:
            errors.append(f"Unsupported frequency '{freq}'")
    for label, mode in (("monthly_mode", ing.monthly_mode), ("annual_mode", ing.annual_mode)):
        if mode not in VALID_MODES:
            errors.append(f"{label} must be one of {VALID_MODES}, got '{mode}'")
    if ing.monthly_mode == "explicit" and not ing.monthly_years:
        errors.append("monthly_mode=explicit requires monthly_years")
    if ing.annual_mode == "explicit" and not ing.annual_financial_years:
        errors.append("annual_mode=explicit requires annual_financial_years")
    if any(m < 1 or m > 12 for m in ing.monthly_months):
        errors.append("monthly_months must be between 1 and 12")
    if not 1 <= settings.api.page_limit <= 200:
        errors.append("page_limit must be between 1 and 200")
    if not settings.api.base_url.startswith(("http://", "https://")):
        errors.append("api base_url must start with http:// or https://")
    if errors:
        raise ValueError("Invalid configuration: " + "; ".join(errors))
