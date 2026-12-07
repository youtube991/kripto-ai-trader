#!/usr/bin/env python3
"""Create and verify a PostgreSQL custom-format backup, then upload it to S3-compatible storage."""
from __future__ import annotations
import hashlib, os, subprocess, tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse

SERVICE_NAME = "kripto_ai_trader_backup"

def postgres_service_config(database_url: str) -> str:
    parsed = urlparse(database_url)
    if parsed.scheme not in {"postgres", "postgresql"} or not parsed.hostname or not parsed.path.strip("/"):
        raise ValueError("DATABASE_URL must be a valid PostgreSQL URL")
    values = {
        "host": parsed.hostname, "port": str(parsed.port or 5432),
        "dbname": unquote(parsed.path.lstrip("/")), "user": unquote(parsed.username or ""),
        "password": unquote(parsed.password or ""), "sslmode": "require",
    }
    if parsed.query:
        for part in parsed.query.split("&"):
            if part.startswith("sslmode="):
                values["sslmode"] = unquote(part.split("=", 1)[1])
    if any("\n" in value or "\r" in value for value in values.values()):
        raise ValueError("PostgreSQL connection fields contain invalid line breaks")
    def quote(value):
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return "[" + SERVICE_NAME + "]\n" + "".join(key + "=" + quote(value) + "\n" for key, value in values.items())

def main() -> int:
    database_url = os.environ.get("DATABASE_URL", "")
    bucket = os.environ.get("BACKUP_S3_BUCKET", "")
    if not database_url or not bucket:
        raise SystemExit("DATABASE_URL and BACKUP_S3_BUCKET are required")
    prefix = os.environ.get("BACKUP_S3_PREFIX", "kripto-ai-trader/postgres").strip("/")
    region = os.environ.get("BACKUP_S3_REGION", "eu-central-1")
    timeout = max(60, int(os.environ.get("BACKUP_TIMEOUT_SECONDS", "1800")))
    import boto3
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    key = (prefix + "/" if prefix else "") + timestamp + ".dump"
    with tempfile.TemporaryDirectory(prefix="kripto-db-backup-") as tmp:
        root = Path(tmp)
        service_file, dump_file = root / "pg_service.conf", root / "database.dump"
        service_file.write_text(postgres_service_config(database_url), encoding="utf-8")
        service_file.chmod(0o600)
        env = os.environ.copy()
        env["PGSERVICEFILE"] = str(service_file)
        result = subprocess.run(
            ["pg_dump", "--no-password", "--format=custom", "--no-owner", "--no-acl",
             "--file", str(dump_file), "service=" + SERVICE_NAME],
            env=env, capture_output=True, text=True, timeout=timeout, check=False)
        if result.returncode != 0:
            raise RuntimeError("pg_dump failed (exit " + str(result.returncode) + "); inspect backup job logs.")
        if not dump_file.is_file() or dump_file.stat().st_size == 0:
            raise RuntimeError("pg_dump produced an empty archive")
        verify = subprocess.run(["pg_restore", "--list", str(dump_file)],
                                capture_output=True, text=True, timeout=timeout, check=False)
        if verify.returncode != 0 or not verify.stdout.strip():
            raise RuntimeError("Backup archive validation failed; upload aborted.")
        hasher = hashlib.sha256()\n        with dump_file.open("rb") as source:\n            for chunk in iter(lambda: source.read(1024 * 1024), b""):\n                hasher.update(chunk)\n        digest = hasher.hexdigest()
        client = boto3.client("s3", endpoint_url=os.environ.get("BACKUP_S3_ENDPOINT_URL") or None,
                              region_name=region)
        with dump_file.open("rb") as stream:
            client.upload_fileobj(stream, bucket, key,
                ExtraArgs={"Metadata": {"sha256": digest}, "ServerSideEncryption": "AES256"})
    print("Backup uploaded and locally validated: s3://" + bucket + "/" + key + " (sha256=" + digest + ")")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
