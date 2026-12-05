"""The six data-quality checks, driven entirely by dq_rules.yaml  [Owner: E2].

  1. Nulls                 required columns            -> null_check
  2. Duplicates            unique keys                 -> duplicate_check
  3. Schema / Types        type + allowed values       -> schema_check
  4. Row Count             min_rows (batch level)      -> row_count_check  (fails the batch)
  5. Referential Integrity vs curated.<table>          -> referential_integrity
  6. Medical Ranges        ranges + date_order         -> range_check

Row-level checks never raise: they flag records.  Every rejected record gets
ONE quarantine row: failed_rule = the first rule that hit (execution order
above, row-count aside), rejection_reason = ALL reasons joined with "; ".
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Set, Tuple

import numpy as np
import pandas as pd

from .exceptions import ConfigError, SchemaMismatchError

RULE_NULL = "null_check"
RULE_SCHEMA = "schema_check"
RULE_RANGE = "range_check"
RULE_DUPLICATE = "duplicate_check"
RULE_REFERENTIAL = "referential_integrity"
RULE_ROW_COUNT = "row_count_check"

# execution order == priority for "primary" failed_rule
ROW_LEVEL_RULES = [RULE_NULL, RULE_SCHEMA, RULE_RANGE, RULE_DUPLICATE, RULE_REFERENTIAL]
ALL_RULES = ROW_LEVEL_RULES + [RULE_ROW_COUNT]

_DATE_PREFIX = re.compile(r"^\d{4}-\d{2}-\d{2}")


@dataclass
class ValidationResult:
    valid: pd.DataFrame                 # typed + normalised rows (python-native values)
    rejected: pd.DataFrame              # one row per rejected record
    total: int
    errors_by_rule: Dict[str, int] = field(default_factory=dict)   # primary rule, sums to len(rejected)
    rule_hits: Dict[str, int] = field(default_factory=dict)        # every hit (a row can hit several)


# ----------------------------------------------------------------------
# batch-level checks
# ----------------------------------------------------------------------
def check_columns(df: pd.DataFrame, source_cfg: dict) -> None:
    """All columns declared in dq_rules.yaml must exist in the staging file."""
    missing = [c for c in source_cfg["columns"] if c not in df.columns]
    if missing:
        raise SchemaMismatchError(
            f"Staging file for '{source_cfg.get('name', '?')}' is missing columns: {', '.join(missing)}"
        )


def check_row_count(n_rows: int, source_cfg: dict) -> Optional[str]:
    """Return an error message when the batch is too small (None when OK)."""
    min_rows = int(source_cfg["row_count"]["min_rows"])
    if n_rows < min_rows:
        return f"Row count check failed: {n_rows} rows (minimum required {min_rows})"
    return None


# ----------------------------------------------------------------------
# type parsing
# ----------------------------------------------------------------------
def parse_series(series: pd.Series, ctype: str) -> Tuple[pd.Series, pd.Series]:
    """Return (parsed_values, bad_mask). Nulls are NOT bad (null_check owns them)."""
    s = series.astype(object)
    notnull = s.notna()
    idx = s.index
    if ctype == "string":
        return s, pd.Series(False, index=idx)

    if ctype in ("int", "float"):
        num = pd.to_numeric(s, errors="coerce").astype("float64").to_numpy()
        finite = np.isfinite(num)
        bad = notnull.to_numpy() & ~finite
        if ctype == "int":
            with np.errstate(invalid="ignore"):
                bad |= notnull.to_numpy() & finite & (num != np.floor(num))
        num = np.where(bad, np.nan, num)
        return pd.Series(num, index=idx, dtype="float64"), pd.Series(bad, index=idx)

    if ctype in ("date", "datetime"):
        if len(s) == 0:
            return pd.Series(pd.to_datetime([]), index=idx), pd.Series(False, index=idx)
        looks_ok = notnull & s.astype(str).str.match(_DATE_PREFIX)
        candidate = s.where(looks_ok)
        parsed = pd.to_datetime(candidate, format="ISO8601", errors="coerce", utc=True)
        parsed = parsed.dt.tz_localize(None)   # everything is treated as UTC-naive
        bad = notnull & parsed.isna()
        return parsed, bad

    raise ConfigError(f"Unknown column type {ctype!r}")


def _bound(value, ctype: str, today: pd.Timestamp):
    if value is None:
        return None
    if ctype in ("date", "datetime"):
        if isinstance(value, str) and value.strip().lower() == "today":
            return today
        return pd.Timestamp(value).tz_localize(None) if pd.Timestamp(value).tzinfo else pd.Timestamp(value)
    return float(value)


# ----------------------------------------------------------------------
# main entry point
# ----------------------------------------------------------------------
def validate_dataframe(
    df: pd.DataFrame,
    source_cfg: dict,
    reference_data: Optional[Dict[Tuple[str, str], Set[str]]] = None,
    today: Optional[pd.Timestamp] = None,
) -> ValidationResult:
    raw = df.reset_index(drop=True)
    n = len(raw)
    cols: dict = source_cfg["columns"]
    reference_data = reference_data or {}
    today = today if today is not None else pd.Timestamp.today().normalize()

    failures: Dict[int, List[Tuple[str, str]]] = {}
    hits = {r: 0 for r in ROW_LEVEL_RULES}

    def flag(mask, rule: str, reason: Callable[[int], str]) -> None:
        mask = np.asarray(mask, dtype=bool)
        for i in np.flatnonzero(mask):
            failures.setdefault(int(i), []).append((rule, reason(int(i))))
            hits[rule] += 1

    def val(col: str, i: int):
        return raw[col].iat[i]

    # ---- 1. Nulls -----------------------------------------------------
    for col, spec in cols.items():
        if spec.get("required"):
            flag(raw[col].isna(), RULE_NULL, lambda i, c=col: f"{c} is null/empty")

    # ---- 3. Schema / types (+ allowed values) -------------------------
    typed: Dict[str, pd.Series] = {}
    for col, spec in cols.items():
        ctype = spec["type"]
        parsed, bad = parse_series(raw[col], ctype)
        typed[col] = parsed
        flag(bad, RULE_SCHEMA,
             lambda i, c=col, t=ctype: f"{c} value {val(c, i)!r} is not a valid {t}")
        allowed = spec.get("allowed")
        if allowed:
            allowed_set = {str(a) for a in allowed}
            mask = raw[col].notna() & ~raw[col].isin(allowed_set)
            flag(mask, RULE_SCHEMA,
                 lambda i, c=col: f"{c} value {val(c, i)!r} not in allowed values {sorted(allowed_set)}")
        pattern = spec.get("pattern")
        if pattern:
            rx = re.compile(pattern)
            mask = raw[col].notna() & ~raw[col].astype(str).map(lambda v: bool(rx.match(v)))
            flag(mask, RULE_SCHEMA, lambda i, c=col: f"{c} value {val(c, i)!r} does not match pattern")

    # ---- 6. Ranges (plain, grouped) and cross-column date order -------
    for r in source_cfg.get("ranges", []):
        col = r["column"]
        ctype = cols[col]["type"]
        values = typed[col]
        if "group_by" in r:
            gcol = r["group_by"]
            for gname, b in r["groups"].items():
                sel = (raw[gcol] == gname).to_numpy()
                lo = _bound(b.get("min"), ctype, today)
                hi = _bound(b.get("max"), ctype, today)
                mask = sel & _outside(values, lo, hi)
                flag(mask, RULE_RANGE,
                     lambda i, c=col, g=gcol, gn=gname, lo=lo, hi=hi:
                     f"{c}={val(c, i)!r} outside [{_fmt(lo)}, {_fmt(hi)}] for {g}='{gn}'")
        else:
            lo = _bound(r.get("min"), ctype, today)
            hi = _bound(r.get("max"), ctype, today)
            flag(_outside(values, lo, hi), RULE_RANGE,
                 lambda i, c=col, lo=lo, hi=hi: f"{c}={val(c, i)!r} outside [{_fmt(lo)}, {_fmt(hi)}]")

    for d in source_cfg.get("date_order", []):
        e, l = typed[d["earlier"]], typed[d["later"]]
        both = e.notna() & l.notna()
        violated = (l < e) if d.get("allow_equal", True) else (l <= e)
        flag((both & violated).to_numpy(), RULE_RANGE,
             lambda i, d=d: f"{d['later']} ({val(d['later'], i)}) is earlier than {d['earlier']} ({val(d['earlier'], i)})")

    # ---- 2. Duplicates (keep first record that passed the checks above) ----
    for key in source_cfg.get("unique", []):
        alive = np.array([i not in failures for i in range(n)], dtype=bool)
        key_ok = raw[key].notna().all(axis=1).to_numpy()
        candidates = alive & key_ok
        sub = raw.loc[candidates, key]
        dup = sub.duplicated(keep="first")
        dup_idx = sub.index[dup.to_numpy()]
        mask = np.zeros(n, dtype=bool)
        mask[dup_idx] = True
        flag(mask, RULE_DUPLICATE,
             lambda i, k=key: f"duplicate {'/'.join(k)} = {'/'.join(str(val(c, i)) for c in k)} (first occurrence kept)")

    # ---- 5. Referential integrity ------------------------------------
    for ref in source_cfg.get("referential", []):
        col, rt, rc = ref["column"], ref["ref_table"], ref["ref_column"]
        if (rt, rc) not in reference_data:
            raise ConfigError(f"reference data for {rt}.{rc} was not provided")
        known = reference_data[(rt, rc)]
        mask = raw[col].notna() & ~raw[col].isin(known)
        flag(mask, RULE_REFERENTIAL,
             lambda i, c=col, rt=rt, rc=rc: f"{c} {val(c, i)!r} not found in {rt}.{rc}")

    # ---- split --------------------------------------------------------
    bad_idx = sorted(failures)
    good_mask = np.ones(n, dtype=bool)
    good_mask[bad_idx] = False

    valid = _normalise(raw, typed, cols, good_mask)
    rejected = _build_rejected(raw, failures, source_cfg, bad_idx)

    errors_by_rule = {r: 0 for r in ROW_LEVEL_RULES}
    for i in bad_idx:
        errors_by_rule[failures[i][0][0]] += 1
    return ValidationResult(valid=valid, rejected=rejected, total=n,
                            errors_by_rule=errors_by_rule, rule_hits=hits)


# ----------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------
def _outside(values: pd.Series, lo, hi) -> np.ndarray:
    mask = np.zeros(len(values), dtype=bool)
    present = values.notna().to_numpy()
    if lo is not None:
        mask |= (values < lo).to_numpy()
    if hi is not None:
        mask |= (values > hi).to_numpy()
    return mask & present


def _fmt(b) -> str:
    if b is None:
        return "-inf/+inf"
    if isinstance(b, pd.Timestamp):
        return b.strftime("%Y-%m-%d")
    return f"{b:g}"


def _normalise(raw: pd.DataFrame, typed: Dict[str, pd.Series], cols: dict, good_mask: np.ndarray) -> pd.DataFrame:
    """Typed, python-native frame of the good rows (None for nulls)."""
    out = {}
    for col, spec in cols.items():
        s = typed[col][good_mask]
        ctype = spec["type"]
        if ctype == "date":
            vals = s.dt.strftime("%Y-%m-%d").tolist()
        elif ctype == "datetime":
            vals = s.dt.strftime("%Y-%m-%d %H:%M:%S").tolist()
        elif ctype == "int":
            vals = [None if pd.isna(x) else int(x) for x in s.tolist()]
        elif ctype == "float":
            vals = [None if pd.isna(x) else float(x) for x in s.tolist()]
        else:
            vals = [None if pd.isna(x) else str(x) for x in s.tolist()]
        out[col] = [None if (v is None or (isinstance(v, float) and v != v)) else v for v in vals]
    return pd.DataFrame(out, columns=list(cols))


def _build_rejected(raw, failures, source_cfg, bad_idx) -> pd.DataFrame:
    pk = source_cfg["primary_key"]
    rows = []
    for i in bad_idx:
        rules = [r for r, _ in failures[i]]
        reasons = [m for _, m in failures[i]]
        key_vals = [raw[c].iat[i] for c in pk]
        record_key = None if any(v is None for v in key_vals) else "/".join(str(v) for v in key_vals)
        payload = {c: (None if pd.isna(raw[c].iat[i]) else raw[c].iat[i]) for c in raw.columns}
        rows.append({
            "row_number": i + 2,                       # line number in the CSV (header = line 1)
            "record_key": record_key,
            "failed_rule": rules[0],
            "rules_hit": ",".join(dict.fromkeys(rules)),
            "rejection_reason": "; ".join(reasons),
            "raw_payload": json.dumps(payload, ensure_ascii=False, default=str),
        })
    return pd.DataFrame(rows, columns=["row_number", "record_key", "failed_rule", "rules_hit",
                                       "rejection_reason", "raw_payload"])
