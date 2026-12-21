import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
import json
from dotenv import load_dotenv

from pifitness.core.db import qec, one_sql_result, con_cur, sql_to_dict, get_log_tables
from pifitness.core.utils import list_to_dict_by_key
from pifitness.core.logging import log_app_event, elapsed_ms, start_timer
import os

load_dotenv()


def nightly_maintenance(days_to_keep=365):
    # Truncates Log files
    # Vacuums the database
    # Optimizes weekly
    # Reindexes and does a full vacuum monthly
    # Verifies the most recent backup is readable
    # Runs health checks before and after maintenance

    st = start_timer()  # Track elapsed seconds

    # Health snapshot before maintenance
    log_app_event(cat="DB Maintenance", desc="Starting Health Pre-Check")
    try:
        overall, checks = run_health_checks()
        print(f"Health check before maintenance: {overall}")
        log_app_event(cat="DB Maintenance", desc="Health Pre-Check Complete")
    except Exception as e:
        log_app_event(cat="DB Maintenance", desc="Pre-maint health check failed", err=e)

    conn, cursor = con_cur()

    try:
        conn.autocommit = True

        # 1. Delete old log rows
        logging_tables = get_log_tables()
        for log_table in logging_tables:
            del_sql = f"""
                        DELETE FROM logging.{log_table}
                        WHERE event_time_utc < NOW() - INTERVAL %s;
                    """
            interval = f"{days_to_keep} days"
            qec(del_sql, (interval,))

        # Log stats before VACUUM
        tsql = "SELECT SUM(total_size_mb) from logging.vw_db_size"
        size_before = one_sql_result(tsql)

        # 2. Vacuum
        maint_start = start_timer()
        cursor.execute("VACUUM;")
        maintenance_type = 'daily'

        if datetime.today().weekday() == 6:
            cursor.execute("ANALYZE;")
            maintenance_type = 'weekly'

        if datetime.today().day == 1:
            cursor.execute("REINDEX DATABASE personal_fitness;")
            cursor.execute("VACUUM FULL;")
            maintenance_type = 'monthly'

        maint_elapsed_ms = elapsed_ms(maint_start)

        # 3. Verify the most recent backup is readable
        try:
            import subprocess as _sub
            from pathlib import Path as _Path
            _backup_dir = _Path("/home/god/Documents/DB_Backups")
            _dumps = sorted(_backup_dir.glob("*.dump"),
                            key=lambda p: p.stat().st_mtime, reverse=True)
            if _dumps:
                _newest = _dumps[0]
                _r = _sub.run(
                    ["/usr/lib/postgresql/18/bin/pg_restore", "--list", str(_newest)],
                    capture_output=True, text=True, timeout=120,
                )
                _mb = _newest.stat().st_size / 1024 / 1024
                if _r.returncode == 0:
                    log_app_event(cat="DB Maintenance",
                                  desc=f"Backup verified: {_newest.name} ({_mb:.0f} MB)")
                else:
                    log_app_event(cat="DB Maintenance",
                                  desc=f"Backup FAILED verification: {_newest.name}: {_r.stderr[:300]}")
            else:
                log_app_event(cat="DB Maintenance", desc="No backups found to verify")
        except Exception as e:
            log_app_event(cat="DB Maintenance", desc="Backup verification error", err=e)

        # 4. Log results
        tsql = """INSERT INTO logging.db_size_log (table_name, total_size_mb, table_size_mb, index_size_mb)
                SELECT table_name, total_size_mb, table_size_mb, index_size_mb FROM logging.vw_db_size"""
        qec(tsql)

        tsql = "SELECT SUM(total_size_mb) from logging.vw_db_size"
        size_after = one_sql_result(tsql)

        # 5. Record total elapsed time
        total_elapsed = elapsed_ms(st)
        log_app_event(cat="DB Maintenance",
                  desc=f"Time {total_elapsed / 1000:.2f}s | Size {size_before:.1f} → {size_after:.1f}MB",
                  exec_time=total_elapsed)

        tsql = """INSERT into logging.db_stats (size_before_mb, size_after_mb, maintenance_time_ms,
                        total_time_ms, maintenance_type)
                        VALUES (%s, %s, %s, %s, %s);"""
        qec(tsql, p=(size_before, size_after, maint_elapsed_ms, total_elapsed, maintenance_type))

        print('Nightly Maintenance success')

    except Exception as e:
        log_app_event(cat="DB Maintenance", desc="Error during maintenance", err=e)
        print(f"Nightly Maintenance failure: {e}")
        conn.close()
        return False

    conn.close()

    # Health snapshot after maintenance
    log_app_event(cat="DB Maintenance", desc="Starting Health Post-Check")
    try:
        overall, checks = run_health_checks()
        print(f"Health check after maintenance: {overall}")
        log_app_event(cat="DB Maintenance", desc="Health Post-Check Complete")
    except Exception as e:
        log_app_event(cat="DB Maintenance", desc="Post-maint health check failed", err=e)

    return True


def backup_database(keep=7):
    # Creates a backup and keeps the most recent 7

    st = start_timer()

    for var in ["PG_BACKUP_LOCATION", "PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASSWORD"]:
        if os.getenv(var) is None:
            if var == 'PG_BACKUP_LOCATION':
                log_app_event(cat="DB Backup", desc="Skipped backup: PG_BACKUP_LOCATION not set (running locally?)")
                print('skipping backup, being run locally')
                return None
            else:
                log_app_event(cat="DB Backup", desc=f"Missing required environment variable: {var}", err=f"Missing required environment variable: {var}")
                raise ValueError(f"Missing required environment variable: {var}")

    backup_dir = Path(os.getenv("PG_BACKUP_LOCATION"))
    host = os.getenv("PG_HOST")
    port = os.getenv("PG_PORT")
    dbname = os.getenv("PG_DB")
    user = os.getenv("PG_USER")


    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_file = os.path.join(backup_dir, f"{dbname}_{timestamp}.dump")

    cmd = [
        "pg_dump",
        "-h", host,
        "-p", str(port),
        "-U", user,
        "-d", dbname,
        "-F", "c",
        "-f", backup_file
    ]

    env = os.environ.copy()

    env["PGPASSWORD"] = os.getenv("PG_PASSWORD")

    try:
        result = subprocess.run(cmd, capture_output=True, text=True, env=env)
    except FileNotFoundError as e:
        log_app_event(cat="DB Backup", desc="pg_dump binary not found on PATH", err=e,
                      exec_time=elapsed_ms(st))
        raise

    dump_elapsed_ms = elapsed_ms(st)

    if result.returncode != 0:
        log_app_event(cat="DB Backup",
                      desc=f"pg_dump failed (rc={result.returncode}): {backup_file}",
                      err=result.stderr, exec_time=dump_elapsed_ms)
        raise RuntimeError(f"Backup failed: {result.stderr}")

    # Prune oldest nightly dumps (exclude test_baseline_* which are managed separately)
    nightly_dumps = sorted(
        p for p in Path(backup_dir).glob("*.dump")
        if not p.name.startswith("test_baseline_")
        and not p.name.startswith("test_clone_source_")
    )
    pruned = []
    while len(nightly_dumps) > keep:
        old = nightly_dumps.pop(0)
        pruned.append(old.name)
        old.unlink()

    total_elapsed = elapsed_ms(st)
    desc = f"Backup created: {Path(backup_file).name} ({dump_elapsed_ms / 1000:.2f}s dump)"
    if pruned:
        desc += f" | Pruned: {', '.join(pruned)}"
    log_app_event(cat="DB Backup", desc=desc, exec_time=total_elapsed)

    # Chain: immediately clone the fresh dump into TEST so the next bootstrap
    # finds TEST clean and skips the restore cycle entirely.
    _clone_dump_to_test(backup_file)

    return backup_file


# ---------------------------------------------------------------------------
# Private helpers for the PRD→TEST nightly clone
# ---------------------------------------------------------------------------

def _write_state_file(path: Path, state: str, **extra):
    """Atomically write a KEY=value state file (same format as deploy/scripts/lib/common.py)."""
    import shlex as _shlex
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    values = {"state": state}
    values.update({k: str(v) for k, v in extra.items()})
    text = "".join(f"{k}={_shlex.quote(str(v))}\n" for k, v in values.items())
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def _clone_dump_to_test(dump_path: str):
    """Restore *dump_path* into the TEST database and record a clean baseline.

    Called by backup_database() immediately after the nightly PRD dump succeeds.
    Skips silently when TEST env vars are absent (non-PRD environments).
    Clone failure is logged AND re-raised so Task #5 fails loudly (the backup
    dump itself has already completed and been logged before this runs).

    Required env vars (add to prd.env):
        TEST_PG_HOST, TEST_PG_PORT, TEST_PG_USER, TEST_PG_PASSWORD,
        TEST_PG_DB, TEST_STATE_FILE
    Also uses:
        PG_HOST, PG_PORT, PG_DB, PG_USER  (PRD connection — safety checks only)
    """
    TEST_MARKER    = "pifitness-test-database"
    BASELINE_PFX   = "test_baseline_"
    KEEP_BASELINES = 3

    test_vars = ["TEST_PG_HOST", "TEST_PG_PORT", "TEST_PG_USER",
                 "TEST_PG_PASSWORD", "TEST_PG_DB", "TEST_STATE_FILE"]
    missing = [v for v in test_vars if os.getenv(v) is None]
    if missing:
        log_app_event(cat="TEST Clone",
                      desc="Skipped: TEST env vars not configured — " + ", ".join(missing))
        return

    st            = start_timer()
    test_host     = os.getenv("TEST_PG_HOST")
    test_port     = os.getenv("TEST_PG_PORT")
    test_user     = os.getenv("TEST_PG_USER")
    test_pw       = os.getenv("TEST_PG_PASSWORD", "")
    test_db       = os.getenv("TEST_PG_DB")
    raw_state_file = (os.getenv("TEST_STATE_FILE") or "").strip()
    prd_host      = os.getenv("PG_HOST")
    prd_port      = os.getenv("PG_PORT")
    prd_db        = os.getenv("PG_DB")
    prd_user      = os.getenv("PG_USER")
    backup_dir    = Path(dump_path).parent

    try:
        if not raw_state_file or "#" in raw_state_file or any(ch.isspace() for ch in raw_state_file):
            raise ValueError(
                f"Invalid TEST_STATE_FILE={raw_state_file!r} (empty or contains inline comment/whitespace)"
            )
        state_file = Path(raw_state_file)

        # --- Safety: refuse if TEST connection targets PRD ------------------
        same_server = (test_host == prd_host and str(test_port) == str(prd_port))
        if same_server and test_db == prd_db:
            raise RuntimeError(
                f"TEST_PG_DB={test_db!r} and PG_DB={prd_db!r} resolve to the same server+database")
        if test_db in ("postgres", "template0", "template1"):
            raise RuntimeError(f"TEST_PG_DB={test_db!r} is a protected system database")
        if test_user == prd_user:
            raise RuntimeError(
                f"TEST_PG_USER and PG_USER are both {test_user!r}; TEST needs its own role")

        env_base   = os.environ.copy()
        env_maint  = {**env_base, "PGPASSWORD": test_pw}   # for psql against 'postgres' db
        env_restore = {**env_base, "PGPASSWORD": test_pw}  # for pg_restore / pg_dump

        def psql_maint(sql, timeout=60):
            r = subprocess.run(
                ["psql", "-h", test_host, "-p", str(test_port), "-U", test_user,
                 "-d", "postgres", "-c", sql, "-t", "-A"],
                capture_output=True, text=True, env=env_maint, timeout=timeout)
            if r.returncode != 0:
                raise RuntimeError(f"psql: {r.stderr.strip()[:300]}")
            return r.stdout.strip()

        # --- Mark dirty BEFORE touching the database -----------------------
        # Crash-safe: preflight reads 'dirty' → forces restore on next deploy.
        _write_state_file(state_file, "dirty")
        log_app_event(cat="TEST Clone",
                      desc=f"STATE_FILE marked dirty; restoring {Path(dump_path).name} → {test_db}")

        # --- Drop and recreate TEST ----------------------------------------
        psql_maint(f'DROP DATABASE IF EXISTS "{test_db}" WITH (FORCE);', timeout=120)
        psql_maint(f'CREATE DATABASE "{test_db}" TEMPLATE template0;', timeout=60)

        # --- pg_restore -----------------------------------------------------
        restore_st  = start_timer()
        r = subprocess.run(
            ["pg_restore", "--no-owner", "--no-privileges", "--no-password",
             f"--host={test_host}", f"--port={test_port}", f"--username={test_user}",
             f"--dbname={test_db}", dump_path],
            capture_output=True, text=True, env=env_restore, timeout=7200)
        restore_s = elapsed_ms(restore_st) / 1000

        # rc=1 means warnings only; check for actual errors excluding the
        # harmless "COMMENT ON EXTENSION plpgsql must be owner" non-superuser warning.
        if r.returncode not in (0, 1):
            raise RuntimeError(f"pg_restore rc={r.returncode}: {r.stderr[:400]}")
        fatal = [
            ln for ln in (r.stdout + r.stderr).splitlines()
            if "error:" in ln.lower()
            and not ("extension plpgsql" in ln.lower() and "comment" in ln.lower())
        ]
        if fatal:
            raise RuntimeError(f"pg_restore fatal error: {fatal[0][:300]}")
        log_app_event(cat="TEST Clone", desc=f"Restore complete ({restore_s:.1f}s)")

        # --- Set TEST marker comment ----------------------------------------
        psql_maint(f"COMMENT ON DATABASE \"{test_db}\" IS '{TEST_MARKER}';")
        marker_back = psql_maint(
            f"SELECT coalesce(shobj_description(oid, 'pg_database'), '') "
            f"FROM pg_database WHERE datname = '{test_db}'")
        if marker_back != TEST_MARKER:
            raise RuntimeError(f"TEST marker verification failed (got {marker_back!r})")

        # --- Dump TEST → clean baseline ------------------------------------
        ts           = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        baseline     = backup_dir / f"{BASELINE_PFX}{ts}.dump"
        partial      = Path(str(baseline) + ".partial")
        r = subprocess.run(
            ["pg_dump", "-Fc", "--no-password",
             f"--host={test_host}", f"--port={test_port}", f"--username={test_user}",
             f"--dbname={test_db}", "--file", str(partial)],
            capture_output=True, text=True, env=env_restore, timeout=7200)
        if r.returncode != 0:
            raise RuntimeError(f"pg_dump TEST baseline failed: {r.stderr[:300]}")
        partial.replace(baseline)
        bl_mb = baseline.stat().st_size / 1024 / 1024

        # --- Write STATE_FILE clean (atomic) --------------------------------
        _write_state_file(state_file, "clean", baseline_dump=str(baseline))

        # --- Prune old test_baseline_* files --------------------------------
        old_bl = sorted(backup_dir.glob(f"{BASELINE_PFX}*.dump"),
                        key=lambda p: p.stat().st_mtime)
        pruned_bl = []
        while len(old_bl) > KEEP_BASELINES:
            v = old_bl.pop(0)
            try:
                v.unlink()
                pruned_bl.append(v.name)
            except OSError:
                pass

        total_s = elapsed_ms(st) / 1000
        desc = (f"TEST clone complete in {total_s:.1f}s — "
                f"baseline {baseline.name} ({bl_mb:.0f} MB), STATE_FILE=clean")
        if pruned_bl:
            desc += f" | Pruned: {', '.join(pruned_bl)}"
        log_app_event(cat="TEST Clone", desc=desc, exec_time=int(total_s * 1000))

    except Exception as e:
        # Leave STATE_FILE dirty — preflight will force a restore on next deploy.
        log_app_event(cat="TEST Clone",
                      desc="FAILED — STATE_FILE left dirty; next bootstrap will restore",
                      err=str(e))
        raise RuntimeError(f"TEST Clone failed (backup dump already succeeded): {e}") from e


def run_health_checks():
    """
    Runs DB, backup, and hardware checks. Writes results to
    logging.health_checks (one row per check) and to
    /home/god/Documents/PiFitness_Local/health_status.json for the frontend.

    Returns (overall, checks) where overall is 'ok' | 'warn' | 'critical'.
    """
    checks = []
    PiFitness = Path("/home/god/Documents/PiFitness_Local")
    BackupDir = Path("/home/god/Documents/DB_Backups")

    # 1. DB checksum failures (from the running server's stats)
    row = one_sql_result("""
        SELECT checksum_failures FROM pg_stat_database
        WHERE datname = current_database()
    """) or 0
    checks.append({
        "name": "pg_checksum_failures",
        "status": "ok" if row == 0 else "critical",
        "value": row,
        "message": f"{row} checksum failures reported by PostgreSQL",
    })

    # 2. Long-running queries (>5 min)
    row = one_sql_result("""
        SELECT count(*) FROM pg_stat_activity
        WHERE state <> 'idle'
          AND now() - query_start > interval '5 minutes'
          AND pid <> pg_backend_pid()
    """) or 0
    checks.append({
        "name": "long_running_queries",
        "status": "ok" if row == 0 else "warn",
        "value": row,
        "message": f"{row} queries running longer than 5 minutes",
    })

    # 3. Backup freshness
    dumps = sorted(BackupDir.glob("*.dump"),
                   key=lambda p: p.stat().st_mtime, reverse=True)
    if not dumps:
        checks.append({
            "name": "backup_freshness",
            "status": "critical",
            "value": None,
            "message": "No backup files found in DB_Backups",
        })
    else:
        newest = dumps[0]
        age_h = (time.time() - newest.stat().st_mtime) / 3600
        size_mb = newest.stat().st_size / 1024 / 1024
        status = "ok" if age_h < 25 and size_mb > 100 else "warn"
        checks.append({
            "name": "backup_freshness",
            "status": status,
            "value": round(age_h, 1),
            "message": f"Newest dump {newest.name}: {age_h:.1f}h old, {size_mb:.0f}MB",
        })

    # 4. Hardware health (written hourly by the root helper)
    hw_file = PiFitness / "hardware_health.json"
    if not hw_file.exists():
        checks.append({
            "name": "hw_helper",
            "status": "warn",
            "value": None,
            "message": "hardware_health.json not found — helper may not have run yet",
        })
    else:
        age_min = (time.time() - hw_file.stat().st_mtime) / 60
        if age_min > 180:
            checks.append({
                "name": "hw_helper",
                "status": "warn",
                "value": round(age_min),
                "message": f"hardware_health.json is {age_min:.0f} min old",
            })

        hw = {}
        try:
            hw = json.loads(hw_file.read_text())
        except Exception as e:
            checks.append({
                "name": "hw_helper",
                "status": "warn",
                "value": None,
                "message": f"failed to parse hardware_health.json: {e}",
            })

        throttled = hw.get("throttled", "unknown")
        checks.append({
            "name": "undervoltage",
            "status": "ok" if hw.get("throttled_ok") else "critical",
            "value": None,
            "message": f"vcgencmd get_throttled = {throttled}",
        })

        media_raw = hw.get("nvme", {}).get("media_errors", "0")
        try:
            media_int = int(str(media_raw).split()[0])
        except Exception:
            media_int = -1
        checks.append({
            "name": "nvme_media_errors",
            "status": "ok" if media_int == 0 else "critical",
            "value": media_int,
            "message": f"media_errors={media_raw}, spare={hw.get('nvme', {}).get('available_spare', '?')}",
        })

        free_gb = hw.get("disk_free_bytes", 0) / 1024 / 1024 / 1024
        if free_gb > 20:
            disk_status = "ok"
        elif free_gb > 5:
            disk_status = "warn"
        else:
            disk_status = "critical"
        checks.append({
            "name": "disk_free",
            "status": disk_status,
            "value": round(free_gb, 1),
            "message": f"{free_gb:.1f} GB free on /",
        })

    # Overall status
    overall = "ok"
    for c in checks:
        if c["status"] == "critical":
            overall = "critical"
            break
        if c["status"] == "warn" and overall == "ok":
            overall = "warn"

    # Persist to database
    for c in checks:
        try:
            qec(
                """INSERT INTO logging.health_checks
                   (check_name, status, value, message)
                   VALUES (%s, %s, %s, %s)""",
                p=(c["name"], c["status"], c["value"], c["message"]),
            )
        except Exception as e:
            log_app_event(cat="DB Health",
                          desc=f"Failed to write {c['name']}: {e}", err=e)

    # Persist for the frontend
    status_file = PiFitness / "health_status.json"
    tmp = status_file.with_suffix(".tmp")
    tmp.write_text(json.dumps({
        "checked_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "overall": overall,
        "checks": checks,
    }, indent=2))
    tmp.replace(status_file)

    return overall, checks


def run_music_enrichment(single_cap: int = 25, batch_cap: int = 200):
    """Enrich a small batch of un-enriched tracks/artists for recommendation playlists."""
    from pifitness.music.enrichment_job import run_nightly_enrichment

    st = start_timer()
    log_app_event(cat="Recommendations", desc="Starting music enrichment batch")
    try:
        enrich_result = run_nightly_enrichment(single_cap=single_cap, batch_cap=batch_cap)
        log_app_event(
            cat="Recommendations",
            desc=f"Music enrichment batch complete: {enrich_result}",
            exec_time=elapsed_ms(st),
        )
        return enrich_result
    except Exception as e:
        log_app_event(
            cat="Recommendations",
            desc="Music enrichment batch failed",
            err=e,
            exec_time=elapsed_ms(st),
        )
        raise


def populate_recommendations():
    """Score candidates and refresh (r) recommendation playlists."""
    from pifitness.music.recommender import refresh_all_recommendations

    st = start_timer()
    log_app_event(cat="Recommendations", desc="Starting recommendation population")
    try:
        rec_result = refresh_all_recommendations()
        log_app_event(
            cat="Recommendations",
            desc=f"Recommendation population complete: {rec_result}",
            exec_time=elapsed_ms(st),
        )
        return rec_result
    except Exception as e:
        log_app_event(
            cat="Recommendations",
            desc="Recommendation population failed",
            err=e,
            exec_time=elapsed_ms(st),
        )
        raise


def nightly_recommendations(single_cap: int = 25, batch_cap: int = 200):
    """Run music enrichment followed by recommendation generation."""
    from pifitness.music.enrichment_job import run_nightly_enrichment
    from pifitness.music.recommender import refresh_all_recommendations

    st = start_timer()
    log_app_event(cat="Recommendations", desc="Starting nightly enrichment and recommendations")
    try:
        enrich_result = run_nightly_enrichment(single_cap=single_cap, batch_cap=batch_cap)
        rec_result = refresh_all_recommendations()
        log_app_event(
            cat="Recommendations",
            desc=f"Nightly recommendations complete: enriched={enrich_result}, recs={rec_result}",
            exec_time=elapsed_ms(st),
        )
        return {"enrichment": enrich_result, "recommendations": rec_result}
    except Exception as e:
        log_app_event(
            cat="Recommendations",
            desc="Nightly recommendations failed",
            err=e,
            exec_time=elapsed_ms(st),
        )
        raise
