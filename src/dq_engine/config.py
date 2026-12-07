"""Load + validate config/dq_rules.yaml and merge `defaults` into every source."""
from __future__ import annotations

import copy
import os
import re
from pathlib import Path

import yaml

from .exceptions import ConfigError

VALID_TYPES = {"string", "int", "float", "date", "datetime"}
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def default_rules_path() -> Path:
    env = os.getenv("DQ_RULES_PATH")
    if env:
        return Path(env)
    return Path(__file__).resolve().parents[2] / "config" / "dq_rules.yaml"


def load_rules(path=None) -> dict:
    """Read YAML (or accept an already-parsed dict) and return validated rules."""
    if isinstance(path, dict):
        raw = path
    else:
        p = Path(path) if path else default_rules_path()
        if not p.exists():
            raise ConfigError(f"DQ rules file not found: {p}")
        with open(p, "r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
    return validate_rules(raw)


def split_table(qualified: str):
    parts = str(qualified).split(".")
    if len(parts) != 2 or not all(_IDENT.match(x) for x in parts):
        raise ConfigError(f"Table must look like schema.table, got {qualified!r}")
    return parts[0], parts[1]


def check_identifier(name: str) -> str:
    if not _IDENT.match(str(name)):
        raise ConfigError(f"Unsafe SQL identifier: {name!r}")
    return name


def validate_rules(raw: dict) -> dict:
    rules = copy.deepcopy(raw)
    defaults = rules.setdefault("defaults", {})
    defaults.setdefault("max_rejection_rate", 0.15)
    defaults.setdefault("min_rows", 1)
    defaults.setdefault("quarantine_on_breach", True)
    defaults.setdefault("staging_path", "staging/{source}/batch_id={batch_id}/data.csv")
    defaults.setdefault("curated_path", "curated/{source}/batch_id={batch_id}/data.csv")
    defaults.setdefault("quarantine_path", "quarantine/{source}/batch_id={batch_id}/rejected.csv")
    defaults.setdefault("metadata_columns", {})

    sources = rules.get("sources")
    if not isinstance(sources, dict) or not sources:
        raise ConfigError("dq_rules.yaml must define at least one entry under 'sources'")

    for name, src in sources.items():
        check_identifier(name)
        if not isinstance(src, dict):
            raise ConfigError(f"source '{name}' must be a mapping")
        for key in ("curated_table", "primary_key", "columns"):
            if key not in src:
                raise ConfigError(f"source '{name}': missing '{key}'")
        split_table(src["curated_table"])

        # merge: own columns first, then metadata columns not already declared
        cols = dict(src["columns"])
        for mc, spec in defaults["metadata_columns"].items():
            cols.setdefault(mc, dict(spec))
        for col, spec in cols.items():
            check_identifier(col)
            spec = spec or {}
            cols[col] = spec
            if spec.get("type", "string") not in VALID_TYPES:
                raise ConfigError(f"source '{name}', column '{col}': unknown type {spec.get('type')!r}")
            spec.setdefault("type", "string")
        src["columns"] = cols

        pk = src["primary_key"]
        src["primary_key"] = [pk] if isinstance(pk, str) else list(pk)
        _need_cols(name, cols, src["primary_key"], "primary_key")

        src.setdefault("unique", [list(src["primary_key"])])
        src["unique"] = [[k] if isinstance(k, str) else list(k) for k in src["unique"]]
        for k in src["unique"]:
            _need_cols(name, cols, k, "unique")

        src.setdefault("ranges", [])
        for r in src["ranges"]:
            _need_cols(name, cols, [r.get("column")], "ranges")
            if "group_by" in r:
                _need_cols(name, cols, [r["group_by"]], "ranges.group_by")
                if not isinstance(r.get("groups"), dict):
                    raise ConfigError(f"source '{name}': grouped range on {r['column']} needs 'groups'")
            elif "min" not in r and "max" not in r:
                raise ConfigError(f"source '{name}': range on {r['column']} needs min and/or max")

        src.setdefault("date_order", [])
        for d in src["date_order"]:
            _need_cols(name, cols, [d.get("earlier"), d.get("later")], "date_order")

        src.setdefault("referential", [])
        for r in src["referential"]:
            _need_cols(name, cols, [r.get("column")], "referential")
            split_table(r.get("ref_table"))
            check_identifier(r.get("ref_column"))

        rc = src.setdefault("row_count", {})
        rc.setdefault("min_rows", defaults["min_rows"])
        rate = float(src.setdefault("max_rejection_rate", defaults["max_rejection_rate"]))
        if not 0 < rate <= 1:
            raise ConfigError(f"source '{name}': max_rejection_rate must be in (0, 1]")
        src["max_rejection_rate"] = rate
        src.setdefault("quarantine_on_breach", defaults["quarantine_on_breach"])
        for p in ("staging_path", "curated_path", "quarantine_path"):
            src.setdefault(p, defaults[p])
    return rules


def _need_cols(source, cols, needed, where):
    for c in needed:
        if c not in cols:
            raise ConfigError(f"source '{source}': {where} references unknown column {c!r}")


def get_source_config(rules: dict, source: str) -> dict:
    try:
        cfg = rules["sources"][source]
    except KeyError:
        known = ", ".join(sorted(rules["sources"]))
        raise ConfigError(f"Unknown source_pipeline {source!r}. Configured: {known}")
    cfg = dict(cfg)
    cfg["name"] = source
    return cfg
