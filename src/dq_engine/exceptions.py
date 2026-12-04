"""Exceptions raised by the Centralized DQ Engine  [Owner: E2].

Airflow (E3) only needs to know that run_dq_pipeline() raised: the task fails,
retries kick in and on_failure_callback (E4 alerting) fires.  Every exception
carries ``.result`` - the same stats dict run_dq_pipeline() would have returned -
so E4 can still push metrics for failed runs.
"""


class DataQualityError(Exception):
    error_type = "UNEXPECTED_ERROR"

    def __init__(self, message, result=None):
        super().__init__(message)
        self.result = result or {}


class DataQualityThresholdExceededError(DataQualityError):
    """Rejection rate exceeded max_rejection_rate (default 15%) -> batch fails."""
    error_type = "THRESHOLD_EXCEEDED"


class EmptyBatchError(DataQualityThresholdExceededError):
    """Staging file has fewer rows than row_count.min_rows (e.g. 0 rows)."""
    error_type = "EMPTY_BATCH"


class SchemaMismatchError(DataQualityError):
    """Staging file is missing columns required by dq_rules.yaml."""
    error_type = "SCHEMA_MISMATCH"


class StagingFileNotFoundError(DataQualityError):
    error_type = "STAGING_NOT_FOUND"


class ConfigError(DataQualityError):
    error_type = "CONFIG_ERROR"
