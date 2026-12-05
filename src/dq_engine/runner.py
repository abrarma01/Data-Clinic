"""Entry point of the Centralized DQ Engine  [Owner: E2].

    run_dq_pipeline(source_pipeline, batch_id) -> dict      (contract #3 with E3)

Flow
  read staging -> columns check -> row-count check -> reference data ->
  validate (6 checks) -> THRESHOLD GATE -> route (curated / quarantine / audit)

Threshold gate
  rejection_rate = rejected / total
  * <= max_rejection_rate (15%)  -> clean rows to curated, bad rows to quarantine, status SUCCESS
  * >  max_rejection_rate        -> NOTHING reaches curated; rejected rows are still recorded in
                                    quarantine (forensics), audit row = FAILED and
                                    DataQualityThresholdExceededError is raised
  * 0 rows / empty file          -> EmptyBatchError (subclass of the above)
Airflow turns any raised exception into task failure -> retries -> on_failure_callback.

The returned dict (and ``exc.result`` on failures) is what E4 pushes to Prometheus.
"""
from __future__ import annotations

import logging
import sys
import time
import uuid
from typing import Optional

from . import router
from .config import get_source_config, load_rules
from .exceptions import (DataQualityError, DataQualityThresholdExceededError, EmptyBatchError)
from .reader import read_staging, storage_from_env
from .validators import (ALL_RULES, check_columns, check_row_count, validate_dataframe)

log = logging.getLogger("dq_engine")


def _new_result(source: str, batch_id: str) -> dict:
    return {
        "run_id": str(uuid.uuid4()),
        "source_pipeline": source,
        "batch_id": batch_id,
        "status": "FAILED",                 # flipped to SUCCESS only at the very end
        "error_type": None,
        "error_message": None,
        "total_records": 0,
        "valid_records": 0,
        "rejected_records": 0,
        "rejection_rate": 0.0,              # fraction 0..1
        "rejection_rate_pct": 0.0,          # percent 0..100
        "max_rejection_rate": None,
        "duration_seconds": None,
        "errors_by_rule": {r: 0 for r in ALL_RULES},
        "rule_hits": {r: 0 for r in ALL_RULES},
        "started_at": router.utcnow_iso(),
        "finished_at": None,
    }


def _stamp(result: dict, t0: float) -> None:
    result["finished_at"] = router.utcnow_iso()
    result["duration_seconds"] = round(time.perf_counter() - t0, 4)


def run_dq_pipeline(
    source_pipeline: str,
    batch_id: str,
    *,
    rules_path=None,
    storage=None,
    conn=None,
    push_metrics: bool = True,
) -> dict:
    t0 = time.perf_counter()
    result = _new_result(source_pipeline, batch_id)
    own_conn = conn is None
    audited = False
    log.info("DQ run %s start: source=%s batch=%s", result["run_id"], source_pipeline, batch_id)

    try:
        rules = load_rules(rules_path)
        cfg = get_source_config(rules, source_pipeline)
        result["max_rejection_rate"] = cfg["max_rejection_rate"]

        storage = storage or storage_from_env()
        if conn is None:
            conn = router.connect_from_env()
        router.ensure_all_tables(conn, rules)

        # ---- read + batch-level checks ---------------------------------
        df = read_staging(cfg, source_pipeline, batch_id, storage)
        result["total_records"] = len(df)
        check_columns(df, cfg)
        problem = check_row_count(len(df), cfg)
        if problem:
            result["rule_hits"]["row_count_check"] = 1
            result["errors_by_rule"]["row_count_check"] = 1
            raise EmptyBatchError(problem)

        # ---- row-level checks ------------------------------------------
        refs = router.fetch_reference_keys(conn, cfg)
        vr = validate_dataframe(df, cfg, refs)
        conn.rollback()  # end the read-only transaction (reference lookup)

        result["valid_records"] = len(vr.valid)
        result["rejected_records"] = len(vr.rejected)
        result["rejection_rate"] = round(len(vr.rejected) / vr.total, 6)
        result["rejection_rate_pct"] = round(100.0 * len(vr.rejected) / vr.total, 2)
        for rule, n in vr.errors_by_rule.items():
            result["errors_by_rule"][rule] = n
        for rule, n in vr.rule_hits.items():
            result["rule_hits"][rule] = n

        detected_at = router.utcnow_iso()
        breach = len(vr.rejected) > cfg["max_rejection_rate"] * vr.total + 1e-9

        # ---- THRESHOLD GATE ---------------------------------------------
        if breach:
            msg = (f"Rejection rate {result['rejection_rate_pct']:.2f}% exceeds the allowed "
                   f"{cfg['max_rejection_rate'] * 100:.0f}% for {source_pipeline} / {batch_id} "
                   f"({len(vr.rejected)} of {vr.total} records rejected)")
            result.update(status="FAILED", error_type=DataQualityThresholdExceededError.error_type,
                          error_message=msg)
            if cfg.get("quarantine_on_breach", True):
                router.write_quarantine_file(storage, cfg, source_pipeline, batch_id, vr.rejected, detected_at)
                router.write_quarantine(conn, source_pipeline, batch_id, vr.rejected, detected_at)
            _stamp(result, t0)
            router.write_audit(conn, result)
            conn.commit()
            audited = True
            raise DataQualityThresholdExceededError(msg, result)

        # ---- ROUTE (files first, then one atomic DB transaction) --------
        router.write_curated_file(storage, cfg, source_pipeline, batch_id, vr.valid)
        router.write_quarantine_file(storage, cfg, source_pipeline, batch_id, vr.rejected, detected_at)
        router.load_curated(conn, cfg, vr.valid, detected_at)
        router.write_quarantine(conn, source_pipeline, batch_id, vr.rejected, detected_at)
        result.update(status="SUCCESS", error_type=None, error_message=None)
        _stamp(result, t0)
        router.write_audit(conn, result)
        conn.commit()
        audited = True
        log.info("DQ run %s OK: %d valid, %d rejected (%.2f%%)", result["run_id"],
                 result["valid_records"], result["rejected_records"], result["rejection_rate_pct"])
        return result

    except Exception as exc:
        result["status"] = "FAILED"
        result["error_type"] = result["error_type"] or getattr(exc, "error_type", "UNEXPECTED_ERROR")
        result["error_message"] = result["error_message"] or str(exc)
        if not result["finished_at"]:
            _stamp(result, t0)
        if not audited and conn is not None:
            try:
                conn.rollback()
                router.write_audit(conn, result)
                conn.commit()
            except Exception:  # never mask the real error with an audit failure
                log.exception("Could not write audit row for failed run %s", result["run_id"])
        log.error("DQ run %s FAILED [%s]: %s", result["run_id"], result["error_type"], exc)
        if isinstance(exc, DataQualityError):
            exc.result = result
        raise

    finally:
        if push_metrics:
            _push_metrics(result)
        if own_conn and conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _push_metrics(result: dict) -> None:
    """Best-effort hand-over to E4's library; the DQ outcome never depends on it."""
    try:
        from src.observability.metrics import push_dq_metrics  # type: ignore
    except ImportError:
        log.debug("src.observability.metrics not available - skipping metrics push")
        return
    try:
        push_dq_metrics(result)
    except Exception:
        log.exception("push_dq_metrics failed (ignored)")


def main(argv: Optional[list] = None) -> int:
    """CLI:  python -m src.dq_engine.runner <source_pipeline> <batch_id>"""
    import json

    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 2:
        print("usage: python -m src.dq_engine.runner <source_pipeline> <batch_id>", file=sys.stderr)
        return 2
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        res = run_dq_pipeline(argv[0], argv[1])
    except DataQualityError as exc:
        print(json.dumps(exc.result, indent=2, default=str))
        return 1
    print(json.dumps(res, indent=2, default=str))
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
