#!/usr/bin/env python3
"""tools/db/dev_reset.py - Drop and recreate the DEV database from a template, then stamp the D8 marker.

Role in Feature Development Lifecycle:
- Why it exists: When testing complex database operations, running destructive queries, or testing
  new migrations, the local DEV database can get corrupted or polluted with bad test state. This tool
  resets DEV to a clean baseline and reapplies migrations.
- When it is used: During feature execution and testing when local data mutations need to be quickly
  wiped, or when verifying that pending migrations apply cleanly from scratch.
- Why it is important: Enables fast, safe, local iterative development loops without needing to re-pull
  a full backup over the network from the Raspberry Pi.

Usage:
    python tools/db/dev_reset.py

Steps:
  1. Connect to the postgres admin database on DEV host/port.
  2. Terminate all connections to pifitness_dev.
  3. Create pifitness_dev_template from the current pifitness_dev (template clone).
  4. Drop pifitness_dev.
  5. Recreate pifitness_dev from the template (CREATE DATABASE ... TEMPLATE).
  6. Drop the template.
  7. Stamp the D8 marker: ALTER DATABASE pifitness_dev SET pifitness.env = 'dev'.
  8. Replay pending migrations from deploy/migrations/ onto pifitness_dev.
  9. Print elapsed reset time.

This is a DEV-only safety tool. It never touches PRD.
"""

import os
import re
import sys
import time

# DEV-only: tools must run with APP_ENV=dev (D8). Set before config import so
# load_dotenv does not override it.
os.environ.setdefault("APP_ENV", "dev")

# Ensure backend/ is importable for config
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "backend"))

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

from pifitness.core.config import get_settings


ADMIN_DB = "postgres"
DEV_DB = "pifitness_dev"
TEMPLATE_DB = "pifitness_dev_template"


def _conn_params():
    s = get_settings()
    return dict(
        host=s.db_host,
        port=s.db_port,
        user=s.db_user,
        password=s.db_password,
        sslmode=s.db_sslmode,
    )


def _admin_conn():
    params = _conn_params()
    params["dbname"] = ADMIN_DB
    c = psycopg2.connect(**params)
    c.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    return c


def _terminate_connections(cur, dbname):
    cur.execute(
        """
        SELECT pg_terminate_backend(pid)
        FROM pg_stat_activity
        WHERE datname = %s AND pid <> pg_backend_pid()
        """,
        (dbname,),
    )


def main():
    t0 = time.perf_counter()
    print(f"dev_reset: resetting {DEV_DB} on {get_settings().db_host}:{get_settings().db_port}")

    admin = _admin_conn()
    cur = admin.cursor()

    # Step 1: if DEV exists, clone it into a template database first (preserves
    # TimescaleDB extensions and schema), then drop DEV and recreate from template.
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DEV_DB,))
    dev_exists = cur.fetchone()

    if dev_exists:
        # Clean up any leftover template from a previous run
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (TEMPLATE_DB,))
        if cur.fetchone():
            _terminate_connections(cur, TEMPLATE_DB)
            cur.execute(f'DROP DATABASE "{TEMPLATE_DB}"')
            print(f"  dropped stale template {TEMPLATE_DB}")

        _terminate_connections(cur, DEV_DB)
        cur.execute(f'CREATE DATABASE "{TEMPLATE_DB}" TEMPLATE = "{DEV_DB}"')
        print(f"  created template {TEMPLATE_DB} from {DEV_DB}")

        _terminate_connections(cur, DEV_DB)
        cur.execute(f'DROP DATABASE "{DEV_DB}"')
        print(f"  dropped {DEV_DB}")

    # Step 2: create DEV from template (or fresh if no template/source)
    if dev_exists:
        cur.execute(f'CREATE DATABASE "{DEV_DB}" TEMPLATE = "{TEMPLATE_DB}"')
        print(f"  created {DEV_DB} from template")
        _terminate_connections(cur, TEMPLATE_DB)
        cur.execute(f'DROP DATABASE "{TEMPLATE_DB}"')
        print(f"  dropped template {TEMPLATE_DB}")
    else:
        cur.execute(f'CREATE DATABASE "{DEV_DB}"')
        print(f"  created fresh {DEV_DB}")

    cur.close()
    admin.close()

    # Step 3: stamp the D8 marker on DEV
    dev_params = _conn_params()
    dev_params["dbname"] = DEV_DB
    dev_conn = psycopg2.connect(**dev_params)
    dev_conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    dev_cur = dev_conn.cursor()
    dev_cur.execute("ALTER DATABASE pifitness_dev SET pifitness.env = 'dev'")
    dev_cur.close()
    dev_conn.close()
    print("  stamped pifitness.env = 'dev' on pifitness_dev")

    # Replay pending migrations so DEV converges to the migration baseline
    # after the template clone (or after a PRD restore via sync-prod-to-dev.ps1).
    _replay_pending_migrations()

    elapsed = time.perf_counter() - t0
    print(f"dev_reset: complete in {elapsed:.2f}s")

def _parse_dbmate_up(sql_text: str) -> tuple[str, bool]:
    """Return (up_sql, use_transaction) from a dbmate migration file."""
    use_tx = True
    up_lines: list[str] = []
    in_up = False
    has_down = False
    for line in sql_text.splitlines(keepends=True):
        stripped = line.strip()
        if re.match(r"^--\s*migrate:up\b", stripped):
            in_up = True
            if "transaction:false" in stripped:
                use_tx = False
            continue
        if re.match(r"^--\s*migrate:down\b", stripped):
            has_down = True
            break
        if in_up:
            up_lines.append(line)
    if not in_up:
        raise ValueError("dbmate requires each migration to define an up block with '-- migrate:up'")
    if not has_down:
        raise ValueError("dbmate requires each migration to define a down block with '-- migrate:down'")
    return "".join(up_lines), use_tx


def _replay_pending_migrations():
    """Apply pending dbmate migrations from deploy/migrations/ onto DEV.

    Runs after the template clone or a PRD restore so pifitness_dev converges
    to the current migration baseline using psycopg2 directly.
    """
    dev_params = _conn_params()
    if dev_params.get("host") not in ("localhost", "127.0.0.1"):
        raise RuntimeError(f"Refusing to run dev_reset against non-local host: {dev_params.get('host')}")
    dev_params["dbname"] = DEV_DB

    migrations_dir = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "deploy", "migrations")
    )
    sql_files = sorted(
        f for f in os.listdir(migrations_dir)
        if f.endswith(".sql") and re.match(r"^\d+_", f)
    )

    conn = psycopg2.connect(**dev_params)
    try:
        conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version VARCHAR(128) PRIMARY KEY
            )
            """
        )
        cur.execute("SELECT version::text FROM schema_migrations")
        applied = {row[0] for row in cur.fetchall()}
        cur.close()

        applied_now = 0
        for filename in sql_files:
            version = filename.split("_", 1)[0]
            if version in applied:
                continue
            path = os.path.join(migrations_dir, filename)
            with open(path, "r", encoding="utf-8") as stream:
                up_sql, use_tx = _parse_dbmate_up(stream.read())

            if use_tx:
                conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_READ_COMMITTED)
                with conn:
                    with conn.cursor() as mcur:
                        if up_sql.strip():
                            mcur.execute(up_sql)
                        mcur.execute(
                            "INSERT INTO schema_migrations (version) VALUES (%s)",
                            (version,),
                        )
            else:
                conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
                with conn.cursor() as mcur:
                    if up_sql.strip():
                        mcur.execute(up_sql)
                    mcur.execute(
                        "INSERT INTO schema_migrations (version) VALUES (%s)",
                        (version,),
                    )
            print(f"  applied migration {filename}")
            applied_now += 1
        if applied_now == 0:
            print("  all migrations already applied")
    finally:
        conn.close()


if __name__ == "__main__":
    main()