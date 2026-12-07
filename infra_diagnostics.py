"""Read-only infrastructure diagnostics; contains no credentials or trading actions."""
from __future__ import annotations


def build_storage_report(backend, database_size_bytes, table_counts, uptime_seconds, database_version=None):
    backend = str(backend or "unknown").lower()
    counts = {str(k): max(0, int(v)) for k, v in (table_counts or {}).items()}
    size = max(0, int(database_size_bytes or 0))
    is_postgres = backend in {"postgres", "postgresql"}
    warnings = []
    if not is_postgres:
        warnings.append("SQLite/local-file storage may be lost on Render restart or deploy.")
    else:
        warnings.append("Managed database detected; external backup and restore verification are still required.")
    return {
        "backend": "postgresql" if is_postgres else backend,
        "durability_class": "managed_database" if is_postgres else "local_filesystem_unverified",
        "database_size_bytes": size,
        "table_rows": counts,
        "database_version": str(database_version) if database_version else None,
        "process_uptime_seconds": round(max(0.0, float(uptime_seconds or 0)), 2),
        "warnings": warnings,
        "credentials_exposed": False,
        "trading_actions_performed": False,
    }
