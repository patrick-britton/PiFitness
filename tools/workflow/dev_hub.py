#!/usr/bin/env python3
"""PiFitness Developer Hub Server (stdlib only).

Serves the unified PiFitness Developer Hub on localhost (default port 8760):
- Dashboard: http://localhost:8760/
- Request Form: http://localhost:8760/request
- UAT Form: http://localhost:8760/uat

Features:
1. Open Request Form (integrated into DevHub at /request)
2. Open UAT Form (integrated into DevHub at /uat)
3. Prep Dev Environment (tools/refresh_dev.ps1)
4. Launch Local Environment (backend uvicorn + frontend next dev) & open http://localhost:3000
5. Launch Bootstrapper (deploy/run-bootstrap.ps1)
6. Merge to Main & Deploy (git checkout main, pull, merge --no-ff, push, checkout feature-test) + Launch Bootstrapper
7. Complete Feature (move .features/descriptions & designs_active to zz_feature_archive, clear .features/design_reference + refresh_dev.ps1)

Usage:
    python tools/workflow/dev_hub.py
    python tools/workflow/dev_hub.py --port 8760 --no-browser
"""

from __future__ import annotations

import argparse
import atexit
import json
import os
import shlex
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

# Add tools/workflow to sys.path so we can import request_form and uat_launcher
WORKFLOW_DIR = Path(__file__).resolve().parent
REPO_ROOT = WORKFLOW_DIR.parents[1]
if str(WORKFLOW_DIR) not in sys.path:
    sys.path.insert(0, str(WORKFLOW_DIR))

import request_form
import uat_launcher

HTML_PATH = WORKFLOW_DIR / "dev_hub.html"
GATE_STATE_FILE = REPO_ROOT / ".features" / "devhub_gate.json"
DESCRIPTIONS_DIR = REPO_ROOT / ".features" / "descriptions"
DESIGNS_ACTIVE_DIR = REPO_ROOT / ".features" / "designs_active"
DESIGN_REFERENCE_DIR = REPO_ROOT / ".features" / "design_reference"
ARCHIVE_DIR = REPO_ROOT / "zz_feature_archive"
REFRESH_DEV_PS1 = REPO_ROOT / "tools" / "refresh_dev.ps1"
BOOTSTRAP_PS1 = REPO_ROOT / "deploy" / "run-bootstrap.ps1"
VENV_PYTHON = REPO_ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
PYTHON = str(VENV_PYTHON) if VENV_PYTHON.is_file() else sys.executable

MAX_BODY_BYTES = 256 * 1024

BACKGROUND_PROCS: list[subprocess.Popen] = []
ACTIVE_STREAMING_PROC: subprocess.Popen | None = None
ACTIVE_PROC_LOCK = threading.Lock()
ACTION_LOCK = threading.Lock()
ACTIVE_ACTION_STATE: dict = {
    "running": False,
    "action": None,
    "started_at": None,
    "gate_pending": False,
    "gate_run_dir": None,
    "cancelled": False,
}


def try_start_action(action: str) -> tuple[bool, str | None]:
    """Atomically claim the server-side action lock if idle."""
    with ACTION_LOCK:
        if ACTIVE_ACTION_STATE["running"]:
            return False, ACTIVE_ACTION_STATE["action"]
        ACTIVE_ACTION_STATE.update({
            "running": True,
            "action": action,
            "started_at": time.time(),
            "gate_pending": False,
            "gate_run_dir": None,
            "cancelled": False,
        })
        return True, None


def _persist_gate_file(pending: bool, run_dir: str | None) -> None:
    """Persist or clear the active manual_gate run directory on disk."""
    try:
        if pending and run_dir:
            GATE_STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
            GATE_STATE_FILE.write_text(
                json.dumps({"gate_run_dir": run_dir, "updated_at": time.time()}),
                encoding="utf-8",
            )
        elif not pending and GATE_STATE_FILE.exists():
            GATE_STATE_FILE.unlink()
    except Exception:
        pass


def _load_persisted_gate_run_dir() -> str | None:
    """Load persisted manual_gate run directory if one exists."""
    try:
        if GATE_STATE_FILE.is_file():
            data = json.loads(GATE_STATE_FILE.read_text(encoding="utf-8"))
            val = data.get("gate_run_dir")
            return str(val).strip() if val else None
    except Exception:
        pass
    return None


def finish_action_state() -> None:
    """Release the server-side action lock."""
    with ACTION_LOCK:
        ACTIVE_ACTION_STATE.update({
            "running": False,
            "action": None,
            "started_at": None,
            "gate_pending": False,
            "gate_run_dir": None,
            "cancelled": False,
        })
    _persist_gate_file(False, None)


def get_action_status() -> dict:
    """Return a snapshot of the server-side action state."""
    with ACTION_LOCK:
        return dict(ACTIVE_ACTION_STATE)


def set_gate_state(pending: bool, run_dir: str | None = None) -> None:
    """Record whether the active action is waiting on the GO / NO-GO gate."""
    with ACTION_LOCK:
        ACTIVE_ACTION_STATE["gate_pending"] = pending
        if run_dir is not None:
            ACTIVE_ACTION_STATE["gate_run_dir"] = run_dir
        effective_dir = ACTIVE_ACTION_STATE.get("gate_run_dir")
    _persist_gate_file(pending, effective_dir)


def cancel_active_action() -> dict:
    """Terminate any active streaming process and clear the action lock."""
    killed_pid = None
    with ACTION_LOCK:
        was_running = ACTIVE_ACTION_STATE["running"]
        action_name = ACTIVE_ACTION_STATE["action"]
        ACTIVE_ACTION_STATE["cancelled"] = True
        ACTIVE_ACTION_STATE["gate_pending"] = False
    with ACTIVE_PROC_LOCK:
        proc = ACTIVE_STREAMING_PROC
        if proc and proc.poll() is None:
            killed_pid = proc.pid
            _kill_pid_tree(proc.pid)
    finish_action_state()
    return {
        "ok": True,
        "was_running": was_running,
        "action": action_name,
        "killed_pid": killed_pid,
    }


def validate_dbmate_migrations(log) -> tuple[bool, list[str]]:
    """Validate deploy/migrations/*.sql against dbmate structural rules."""
    import re

    migrations_dir = REPO_ROOT / "deploy" / "migrations"
    if not migrations_dir.is_dir():
        err = f"Migrations directory not found: {migrations_dir}"
        log(err, "error")
        return False, [err]

    mig_re = re.compile(r"^(\d+).*\.sql$")
    up_re = re.compile(r"^\s*--\s*migrate:up\b", flags=re.IGNORECASE | re.MULTILINE)
    down_re = re.compile(r"^\s*--\s*migrate:down\b", flags=re.IGNORECASE | re.MULTILINE)
    seen_versions: dict[str, str] = {}
    errors: list[str] = []
    warnings: list[str] = []
    checked = 0

    for entry in sorted(migrations_dir.iterdir()):
        if not entry.is_file() or not entry.name.endswith(".sql"):
            continue
        match = mig_re.match(entry.name)
        if not match:
            errors.append(f"{entry.name}: filename must start with numeric version digits")
            continue
        checked += 1
        version = match.group(1)
        if version in seen_versions:
            errors.append(f"{entry.name}: duplicate version '{version}' (also in {seen_versions[version]})")
        else:
            seen_versions[version] = entry.name

        text = entry.read_text(encoding="utf-8", errors="replace")
        up_matches = list(up_re.finditer(text))
        down_matches = list(down_re.finditer(text))

        if len(up_matches) == 0:
            errors.append(f"{entry.name}: missing '-- migrate:up' directive")
            continue
        if len(up_matches) > 1:
            errors.append(f"{entry.name}: multiple '-- migrate:up' directives ({len(up_matches)})")
        if len(down_matches) > 1:
            errors.append(f"{entry.name}: multiple '-- migrate:down' directives ({len(down_matches)})")

        up_start = up_matches[0].end()
        if down_matches:
            down_start = down_matches[0].start()
            if down_start < up_matches[0].start():
                errors.append(f"{entry.name}: '-- migrate:down' appears before '-- migrate:up'")
                continue
            up_body = text[up_start:down_start]
        else:
            warnings.append(f"{entry.name}: missing '-- migrate:down' directive")
            up_body = text[up_start:]

        # Strip SQL line comments before checking for non-empty SQL body.
        non_comment_lines = [
            ln for ln in up_body.splitlines()
            if ln.strip() and not ln.lstrip().startswith("--")
        ]
        if not non_comment_lines:
            errors.append(f"{entry.name}: '-- migrate:up' block contains no SQL statements")

    for w in warnings:
        log(f"  WARN: {w}", "warn")
    for e in errors:
        log(f"  FAIL: {e}", "error")

    if errors:
        log(f"dbmate check FAILED: {len(errors)} error(s) across {checked} migration file(s).", "error")
        return False, errors

    log(f"dbmate check PASSED: {checked} migration file(s) validated ({len(warnings)} warning(s)).", "ok")
    return True, []


def apply_local_dev_migrations(log) -> tuple[bool, str]:
    """Apply pending deploy/migrations/*.sql files to local DEV PostgreSQL only.

    Safely refuses to write unless backend/.env targets localhost/127.0.0.1
    and the connected database reports ``pifitness_dev``. Tracks applied
    versions in ``public.schema_migrations`` (dbmate-compatible format).
    """
    import re

    env_path = REPO_ROOT / "backend" / ".env"
    if not env_path.is_file():
        msg = "backend/.env not found — skipping local migrations."
        log(msg, "warn")
        return False, msg

    env: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip('"').strip("'")

    host = env.get("PG_HOST", "").strip().lower()
    port = int(env.get("PG_PORT", "5432").strip() or "5432")
    dbname = env.get("PG_DB", "").strip()
    user = env.get("PG_USER", "").strip()
    password = env.get("PG_PASSWORD", "")

    if host not in ("localhost", "127.0.0.1", "::1"):
        msg = f"Refusing local migrations: PG_HOST='{host}' is not localhost."
        log(msg, "error")
        return False, msg

    migrations_dir = REPO_ROOT / "deploy" / "migrations"
    if not migrations_dir.is_dir():
        msg = f"Migrations directory not found: {migrations_dir}"
        log(msg, "warn")
        return False, msg

    mig_re = re.compile(r"^(\d+).*\.sql$")
    files: list[tuple[str, Path]] = []
    for entry in sorted(migrations_dir.iterdir()):
        if not entry.is_file():
            continue
        match = mig_re.match(entry.name)
        if match:
            files.append((match.group(1), entry))

    if not files:
        log("No local migration files found.", "info")
        return True, "No migrations found"

    try:
        import psycopg2  # type: ignore[import-untyped]
    except Exception:
        # dev_hub.py may run outside .venv — re-invoke with VENV_PYTHON if available.
        if Path(PYTHON).is_file() and Path(PYTHON).resolve() != Path(sys.executable).resolve():
            res = subprocess.run(
                [str(PYTHON), "-c", (
                    "import sys; sys.path.insert(0, r'" + str(WORKFLOW_DIR) + "'); "
                    "import dev_hub; ok, msg = dev_hub.apply_local_dev_migrations(lambda m, k='info': print(f'{k}:{m}')); "
                    "sys.exit(0 if ok else 1)"
                )],
                capture_output=True,
                text=True,
                **_silent_subprocess_kwargs(),
            )
            for line in (res.stdout or "").splitlines():
                if ":" in line:
                    k, m = line.split(":", 1)
                    log(m, k if k in ("info", "ok", "warn", "error", "heading") else "info")
                elif line.strip():
                    log(line)
            for line in (res.stderr or "").splitlines():
                if line.strip():
                    log(line, "error")
            return res.returncode == 0, "Local migrations completed" if res.returncode == 0 else "Local migrations failed"
        msg = "psycopg2 not available to apply local migrations."
        log(msg, "error")
        return False, msg

    conn = None
    try:
        conn = psycopg2.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
            connect_timeout=5,
        )
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            effective_db = str(cur.fetchone()[0])
            if "dev" not in effective_db.lower():
                conn.rollback()
                msg = f"Refusing local migrations: effective DB '{effective_db}' is not a DEV database."
                log(msg, "error")
                return False, msg

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS public.schema_migrations (
                    version varchar(128) PRIMARY KEY
                )
                """
            )
            cur.execute("SELECT version FROM public.schema_migrations")
            applied = {str(r[0]) for r in cur.fetchall()}
            conn.commit()

        pending = [(ver, path) for ver, path in files if ver not in applied]
        if not pending:
            log(f"Local DEV migrations up to date ({len(applied)} applied).", "ok")
            return True, "Up to date"

        log(f"Applying {len(pending)} pending local DEV migration(s) to {effective_db}...")
        for ver, path in pending:
            sql_text = path.read_text(encoding="utf-8")
            up_match = re.search(
                r"--\s*migrate:up\b(.*?)(?:--\s*migrate:down\b|$)",
                sql_text,
                flags=re.IGNORECASE | re.DOTALL,
            )
            up_sql = up_match.group(1).strip() if up_match else sql_text.strip()
            if not up_sql:
                log(f"  Skipping empty migration: {path.name}", "warn")
                continue
            with conn.cursor() as cur:
                cur.execute(up_sql)
                cur.execute(
                    "INSERT INTO public.schema_migrations (version) VALUES (%s) ON CONFLICT (version) DO NOTHING",
                    (ver,),
                )
            conn.commit()
            log(f"  Applied: {path.name}", "ok")

        return True, f"Applied {len(pending)} migration(s)"
    except Exception as exc:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        msg = f"Local migration failed: {exc}"
        log(msg, "error")
        return False, msg
    finally:
        if conn is not None:
            conn.close()


def deliver_gate_decision(answer: str) -> tuple[bool, str | None, str | None]:
    """Deliver a GO / NO-GO decision via out-of-band SSH gate file, falling back to stdin."""
    if answer not in ("GO", "NO-GO"):
        return False, None, f"Invalid gate answer: {answer!r}"

    status = get_action_status()
    run_dir = status.get("gate_run_dir") or _load_persisted_gate_run_dir()
    ssh_err = None

    if run_dir:
        remote_file = f"{run_dir.rstrip('/')}/manual_gate.decision"
        remote_cmd = f"printf '%s\\n' {shlex.quote(answer)} > {shlex.quote(remote_file)}"
        try:
            res = subprocess.run(
                [
                    "ssh",
                    "-o", "BatchMode=yes",
                    "-o", "ConnectTimeout=5",
                    "god@pfpi",
                    remote_cmd,
                ],
                capture_output=True,
                text=True,
                timeout=8,
                **_silent_subprocess_kwargs(),
            )
            if res.returncode == 0:
                set_gate_state(False)
                return True, "ssh_file", None
            ssh_err = (res.stderr or res.stdout or f"ssh exit {res.returncode}").strip()
        except Exception as e:
            ssh_err = str(e)

    if write_active_proc_stdin(f"{answer}\n"):
        set_gate_state(False)
        return True, "stdin", None

    err = ssh_err or "No active process or gate run directory to receive decision."
    return False, None, err


def set_active_proc(proc: subprocess.Popen | None) -> None:
    global ACTIVE_STREAMING_PROC
    with ACTIVE_PROC_LOCK:
        ACTIVE_STREAMING_PROC = proc


def write_active_proc_stdin(text: str) -> bool:
    with ACTIVE_PROC_LOCK:
        proc = ACTIVE_STREAMING_PROC
        if proc and proc.poll() is None and proc.stdin:
            try:
                proc.stdin.write(text)
                proc.stdin.flush()
                return True
            except (BrokenPipeError, OSError):
                return False
        return False


def _kill_pid_tree(pid: int) -> None:
    """Terminate a process and all of its children."""
    if pid <= 0 or pid == os.getpid():
        return
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                capture_output=True,
                timeout=5,
                **_silent_subprocess_kwargs(),
            )
        except Exception:
            pass
    else:
        try:
            os.kill(pid, 15)
        except OSError:
            pass


def cleanup_background_procs() -> None:
    for proc in BACKGROUND_PROCS:
        if proc.poll() is None:
            _kill_pid_tree(proc.pid)
    BACKGROUND_PROCS.clear()
    with ACTIVE_PROC_LOCK:
        if ACTIVE_STREAMING_PROC and ACTIVE_STREAMING_PROC.poll() is None:
            _kill_pid_tree(ACTIVE_STREAMING_PROC.pid)


atexit.register(cleanup_background_procs)


def is_port_open(port: int, host: str = "127.0.0.1") -> bool:
    """Check if a port is currently accepting TCP connections."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.3)
            return s.connect_ex((host, port)) == 0
    except OSError:
        return False


def is_http_healthy(url: str, timeout: float = 1.5) -> bool:
    """Return True if an HTTP GET responds with status < 500 within timeout."""
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status < 500
    except urllib.error.HTTPError as e:
        return e.code < 500
    except Exception:
        return False


def _find_listening_pids(ports: tuple[int, ...]) -> set[int]:
    """Return PIDs currently listening on any of the given TCP ports."""
    pids: set[int] = set()
    if os.name != "nt":
        return pids
    try:
        res = subprocess.run(
            ["netstat", "-ano", "-p", "TCP"],
            capture_output=True,
            text=True,
            timeout=4,
            **_silent_subprocess_kwargs(),
        )
        port_tokens = {f":{p}" for p in ports}
        for line in res.stdout.splitlines():
            parts = line.split()
            if len(parts) >= 5 and parts[3].upper() == "LISTENING":
                local_addr = parts[1]
                if any(local_addr.endswith(tok) for tok in port_tokens):
                    try:
                        pid = int(parts[4])
                        if pid > 0 and pid != os.getpid():
                            pids.add(pid)
                    except ValueError:
                        pass
    except Exception:
        pass
    return pids


def stop_local_services(ports: tuple[int, ...], log) -> None:
    """Safely shut down tracked background processes and any listeners on ports."""
    had_tracked = any(p.poll() is None for p in BACKGROUND_PROCS)
    if had_tracked:
        for proc in list(BACKGROUND_PROCS):
            if proc.poll() is None:
                log(f"Stopping managed process PID {proc.pid}...")
                _kill_pid_tree(proc.pid)
        BACKGROUND_PROCS.clear()

    listening_pids = _find_listening_pids(ports)
    for pid in sorted(listening_pids):
        log(f"Stopping process PID {pid} listening on local port...")
        _kill_pid_tree(pid)

    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if not any(is_port_open(p) for p in ports):
            break
        time.sleep(0.25)

    lock_file = REPO_ROOT / "frontend" / "pifitness" / ".next" / "dev" / "lock"
    if lock_file.exists():
        try:
            lock_file.unlink()
            log("Cleared stale Next.js dev lock file.")
        except OSError:
            pass


def _silent_subprocess_kwargs() -> dict:
    """Return creationflags and startupinfo to ensure no console windows ever appear on Windows."""
    kwargs = {}
    if os.name == "nt":
        kwargs["creationflags"] = subprocess.CREATE_NO_WINDOW
        si = subprocess.STARTUPINFO()
        si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        si.wShowWindow = 0  # SW_HIDE
        kwargs["startupinfo"] = si
    return kwargs


def get_git_branch() -> str:
    """Get current git branch name."""
    try:
        res = subprocess.run(
            ["git", "branch", "--show-current"],
            capture_output=True,
            text=True,
            cwd=str(REPO_ROOT),
            timeout=3,
            **_silent_subprocess_kwargs(),
        )
        return res.stdout.strip() or "unknown"
    except Exception:
        return "error"


def get_docker_dev_db_status() -> str:
    """Check if pifitness-dev-db container is running."""
    try:
        res = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Status}}", "pifitness-dev-db"],
            capture_output=True,
            text=True,
            timeout=3,
            **_silent_subprocess_kwargs(),
        )
        status = res.stdout.strip()
        return status if status else "not found"
    except Exception:
        return "docker unavailable"


def get_active_features() -> dict:
    """List active feature files in descriptions and designs_active."""
    descriptions: list[str] = []
    if DESCRIPTIONS_DIR.is_dir():
        for p in DESCRIPTIONS_DIR.iterdir():
            if p.is_file() and p.name != ".gitkeep":
                descriptions.append(p.name)

    designs: list[str] = []
    if DESIGNS_ACTIVE_DIR.is_dir():
        for p in DESIGNS_ACTIVE_DIR.iterdir():
            if p.is_file() and p.name != ".gitkeep":
                designs.append(p.name)

    return {
        "descriptions": sorted(descriptions),
        "designs_active": sorted(designs),
    }


def archive_feature_files() -> list[str]:
    """Move all files from descriptions and designs_active to zz_feature_archive."""
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    moved: list[str] = []

    for source_dir in (DESCRIPTIONS_DIR, DESIGNS_ACTIVE_DIR):
        if not source_dir.is_dir():
            continue
        for file_path in list(source_dir.iterdir()):
            if file_path.is_file() and file_path.name != ".gitkeep":
                source_resolved = file_path.resolve()
                dest_path = ARCHIVE_DIR / file_path.name
                if dest_path.exists():
                    timestamp = time.strftime("%Y%m%d_%H%M%S")
                    stem = file_path.stem
                    suffix = file_path.suffix
                    dest_path = ARCHIVE_DIR / f"{stem}_{timestamp}{suffix}"
                    counter = 1
                    while dest_path.exists():
                        dest_path = ARCHIVE_DIR / f"{stem}_{timestamp}_{counter}{suffix}"
                        counter += 1

                dest_resolved = dest_path.resolve()
                shutil.move(str(source_resolved), str(dest_resolved))

                # Verify source file is removed; if still present, delete explicitly
                if source_resolved.exists():
                    try:
                        source_resolved.unlink()
                    except OSError:
                        pass

                moved.append(f"{file_path.name} -> {dest_path.name}")

    return moved


def clear_design_reference_files() -> list[str]:
    """Delete all files inside .features/design_reference without removing the folder."""
    deleted: list[str] = []
    if not DESIGN_REFERENCE_DIR.is_dir():
        return deleted

    for file_path in list(DESIGN_REFERENCE_DIR.iterdir()):
        if file_path.is_file() and file_path.name != ".gitkeep":
            file_path.unlink()
            deleted.append(file_path.name)

    return deleted


def inject_devhub_link(html_bytes: bytes, current_title: str) -> bytes:
    """Inject a small, subtle 'Back to DevHub' banner button into the integrated forms."""
    pill = (
        b'<div style="position:fixed;top:10px;right:14px;z-index:99999;">'
        b'<a href="javascript:void(0)" onclick="if(window.parent&&window.parent.switchTab){window.parent.switchTab(\'dashboard\');}else{window.location.href=\'/\';}" '
        b'style="display:inline-flex;align-items:center;gap:6px;'
        b'background:var(--surface,#ffffff);color:var(--accent,#0f6a6a);'
        b'border:1px solid var(--rule,#d6dbe0);padding:5px 12px;border-radius:20px;'
        b'font-family:system-ui,sans-serif;font-size:12px;font-weight:600;'
        b'text-decoration:none;box-shadow:0 2px 6px rgba(0,0,0,0.08);cursor:pointer;">'
        b'&larr; DevHub Dashboard</a></div>'
    )
    if b"</body>" in html_bytes:
        return html_bytes.replace(b"</body>", pill + b"</body>", 1)
    return html_bytes + pill


class DevHubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: object) -> None:
        """Silence standard request logging."""
        return

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status: int, obj: object) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send(status, body, "application/json; charset=utf-8")

    def _host_allowed(self) -> bool:
        host = self.headers.get("Host", "").split(":")[0].strip().lower()
        return host in {"127.0.0.1", "localhost", "::1", "[::1]"}

    # ------------------------------------------------------------------ GET
    def do_GET(self) -> None:
        if not self._host_allowed():
            self._json(403, {"error": "Forbidden host."})
            return

        clean_path = self.path.split("?")[0].rstrip("/") or "/"

        # 1. DevHub Dashboard
        if clean_path in ("/", "/index.html"):
            if not HTML_PATH.is_file():
                self._send(404, b"dev_hub.html not found.", "text/plain")
                return
            self._send(200, HTML_PATH.read_bytes(), "text/html; charset=utf-8")
            return

        # 2. Integrated Request Form
        if clean_path in ("/request", "/request_form"):
            if not request_form.HTML_PATH.is_file():
                self._send(404, b"request_form.html not found.", "text/plain")
                return
            html = inject_devhub_link(request_form.HTML_PATH.read_bytes(), "Request Form")
            self._send(200, html, "text/html; charset=utf-8")
            return

        # 3. Integrated UAT Form
        if clean_path in ("/uat", "/uat_launcher"):
            if not uat_launcher.HTML_PATH.is_file():
                self._send(404, b"uat_launcher.html not found.", "text/plain")
                return
            html = inject_devhub_link(uat_launcher.HTML_PATH.read_bytes(), "UAT Form")
            self._send(200, html, "text/html; charset=utf-8")
            return

        # 4. DevHub Status API
        if clean_path == "/api/status":
            be_listening = is_port_open(8000)
            fe_listening = is_port_open(3000)
            status_data = {
                "branch": get_git_branch(),
                "dev_db": get_docker_dev_db_status(),
                "ports": {
                    "backend": is_http_healthy("http://127.0.0.1:8000/api/health") if be_listening else False,
                    "frontend": is_http_healthy("http://127.0.0.1:3000/") if fe_listening else False,
                    "postgres": is_port_open(15432),
                },
                "port_listening": {
                    "backend": be_listening,
                    "frontend": fe_listening,
                },
                "active_features": get_active_features(),
                "active_action": get_action_status(),
            }
            self._json(200, status_data)
            return

        # 5. UAT Data API (called by uat_launcher.html)
        if clean_path == "/api/data":
            try:
                self._json(200, uat_launcher.load_uat_data())
            except RuntimeError as e:
                self._json(503, {"error": str(e)})
            return

        self._json(404, {"error": "Endpoint not found."})

    # ----------------------------------------------------------------- POST
    def do_POST(self) -> None:
        if not self._host_allowed():
            self._json(403, {"error": "Forbidden host."})
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length > MAX_BODY_BYTES:
                self._json(413, {"error": "Request payload too large."})
                return
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            payload = json.loads(raw_body.decode("utf-8") or "{}")
        except Exception as e:
            self._json(400, {"error": f"Invalid JSON payload: {e}"})
            return

        clean_path = self.path.split("?")[0].rstrip("/")

        # 1. Request Form Preview (/api/preview)
        if clean_path == "/api/preview":
            req = request_form.normalise(payload)
            self._json(200, request_form.preview_response(req))
            return

        # 2. Save Endpoint (/api/save) - Handles both Request Form and UAT Form
        if clean_path == "/api/save":
            referer = self.headers.get("Referer", "")
            is_uat = ("verdicts" in payload) or ("/uat" in referer)
            if is_uat:
                self._handle_uat_save(payload)
            else:
                self._handle_request_save(payload)
            return

        # 3. DevHub Action Runner (/api/action)
        if clean_path == "/api/action":
            action = payload.get("action")
            started, existing_action = try_start_action(str(action or ""))
            if not started:
                self._json(409, {
                    "ok": False,
                    "error": f"Action '{existing_action}' is already running. Cancel it before starting another.",
                })
                return
            try:
                self._handle_action_stream(action, payload)
            finally:
                finish_action_state()
            return

        # 3b. Cancel Active Action (/api/action/cancel)
        if clean_path == "/api/action/cancel":
            result = cancel_active_action()
            self._json(200, result)
            return

        # 4. DevHub Gate Decision (/api/gate)
        if clean_path == "/api/gate":
            answer = str(payload.get("answer", "")).strip().upper()
            ok, method, err = deliver_gate_decision(answer)
            if ok:
                self._json(200, {"ok": True, "answer": answer, "method": method})
            else:
                code = 400 if answer not in ("GO", "NO-GO") else 502
                self._json(code, {"ok": False, "error": err})
            return

        # 4b. DevHub Stdin Input (/api/stdin)
        if clean_path == "/api/stdin":
            text = payload.get("input", "")
            if write_active_proc_stdin(text):
                self._json(200, {"ok": True})
            else:
                self._json(400, {"ok": False, "error": "No active process to receive input."})
            return

        # 5. DevHub Safe Shutdown (/api/shutdown)
        if clean_path == "/api/shutdown":
            self._json(200, {"ok": True, "message": "DevHub is shutting down."})

            def _shutdown_server(srv: ThreadingHTTPServer) -> None:
                time.sleep(0.5)
                cleanup_background_procs()
                srv.shutdown()

            threading.Thread(target=_shutdown_server, args=(self.server,), daemon=True).start()
            return

        self._json(404, {"error": "Endpoint not found."})

    def _handle_request_save(self, payload: dict) -> None:
        req = request_form.normalise(payload)
        errors = request_form.validate(req)
        if errors:
            self._json(422, {"errors": errors})
            return

        path = request_form.target_path(req)
        if path.exists() and not req.get("overwrite"):
            self._json(409, {
                "exists": True,
                "path": request_form.display_path(path),
            })
            return

        DESCRIPTIONS_DIR.mkdir(parents=True, exist_ok=True)
        path.write_text(request_form.build_markdown(req), encoding="utf-8", newline="\n")
        self._json(200, {
            "saved": True,
            "path": request_form.display_path(path),
        })

    def _handle_uat_save(self, payload: dict) -> None:
        try:
            data = uat_launcher.load_uat_data()
        except RuntimeError as e:
            self._json(503, {"error": str(e)})
            return

        fid = data["feature_id"]
        verdicts = payload.get("verdicts", [])
        md = uat_launcher.build_feedback_md(data, verdicts)
        feedback_path = DESIGNS_ACTIVE_DIR / f"{fid}_feedback.md"

        overwrite = payload.get("overwrite", False)
        if feedback_path.exists() and not overwrite:
            self._json(409, {
                "exists": True,
                "path": feedback_path.relative_to(REPO_ROOT).as_posix(),
            })
            return

        DESIGNS_ACTIVE_DIR.mkdir(parents=True, exist_ok=True)
        feedback_path.write_text(md, encoding="utf-8", newline="\n")

        import_summary = uat_launcher.run_import(fid)
        self._json(200, {
            "saved": True,
            "path": feedback_path.relative_to(REPO_ROOT).as_posix(),
            "import_summary": import_summary,
        })

    def _send_sse_event(self, event_data: dict) -> bool:
        """Send a single SSE data frame to the client."""
        try:
            msg = f"data: {json.dumps(event_data, ensure_ascii=False)}\n\n".encode("utf-8")
            self.wfile.write(msg)
            self.wfile.flush()
            return True
        except (BrokenPipeError, ConnectionResetError):
            return False

    def _handle_action_stream(self, action: str, payload: dict) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        port = self.server.server_address[1]

        def log(msg: str, kind: str = "info") -> None:
            if "DEVHUB_PROMPT:gonogo" in msg:
                run_dir = None
                marker = "DEVHUB_PROMPT:gonogo:"
                if marker in msg:
                    run_dir = msg.split(marker, 1)[1].strip() or None
                set_gate_state(True, run_dir)
            self._send_sse_event({"type": "log", "line": msg, "kind": kind})

        def finish(success: bool, msg: str, extra: dict | None = None) -> None:
            data = {"type": "done", "success": success, "message": msg}
            if extra:
                data.update(extra)
            self._send_sse_event(data)

        try:
            # 1. Open Request Form (directly on DevHub server)
            if action == "open_request_form":
                log("Switching to integrated Request Form...", "ok")
                finish(True, "Opened Request Form", {"tab": "request"})
                return

            # 2. Open UAT Form (directly on DevHub server)
            if action == "open_uat_form":
                log("Switching to integrated UAT Form...", "ok")
                finish(True, "Opened UAT Form", {"tab": "uat"})
                return

            # 3. Prep Dev Environment
            if action == "prep_dev_env":
                log("Running tools/refresh_dev.ps1 ...", "heading")
                cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(REFRESH_DEV_PS1)]
                self._run_streaming_cmd(cmd, log, finish)
                return

            # 4. Launch Local Environment
            if action == "launch_local_env":
                log("Launching Local Environment...", "heading")
                py_path = str(PYTHON)

                log("Checking local DEV database migrations...")
                mig_ok, _ = apply_local_dev_migrations(log)
                if not mig_ok:
                    log("Continuing launch despite migration warning.", "warn")

                if is_port_open(8000) or is_port_open(3000) or any(p.poll() is None for p in BACKGROUND_PROCS):
                    log("Existing local service(s) detected — safely shutting down before relaunch...")
                    stop_local_services((8000, 3000), log)

                stream_active = threading.Event()
                stream_active.set()

                def _drain_stream(proc: subprocess.Popen, prefix: str) -> None:
                    if not proc.stdout:
                        return
                    try:
                        for line in iter(proc.stdout.readline, ""):
                            if stream_active.is_set():
                                cl = line.rstrip("\r\n")
                                if cl:
                                    log(f"[{prefix}] {cl}")
                    except Exception:
                        pass

                # Backend
                log("Starting FastAPI Backend (uvicorn main:app --reload)...")
                backend_proc = subprocess.Popen(
                    [py_path, "-m", "uvicorn", "main:app", "--reload"],
                    cwd=str(REPO_ROOT / "backend"),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    **_silent_subprocess_kwargs(),
                )
                BACKGROUND_PROCS.append(backend_proc)
                threading.Thread(target=_drain_stream, args=(backend_proc, "backend"), daemon=True).start()
                log(f"Backend process spawned (PID: {backend_proc.pid}).", "ok")

                # Frontend
                log("Starting Next.js Frontend (npm run dev)...")
                frontend_cmd = ["cmd.exe", "/c", "npm run dev"] if os.name == "nt" else ["npm", "run", "dev"]
                frontend_proc = subprocess.Popen(
                    frontend_cmd,
                    cwd=str(REPO_ROOT / "frontend" / "pifitness"),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    **_silent_subprocess_kwargs(),
                )
                BACKGROUND_PROCS.append(frontend_proc)
                threading.Thread(target=_drain_stream, args=(frontend_proc, "frontend"), daemon=True).start()
                log(f"Frontend process spawned (PID: {frontend_proc.pid}).", "ok")

                log("Waiting for local HTTP health checks...")
                be_ok = False
                fe_ok = False
                try:
                    for _ in range(20):
                        if not be_ok:
                            be_ok = is_http_healthy("http://127.0.0.1:8000/api/health", timeout=1.0)
                        if not fe_ok:
                            fe_ok = is_http_healthy("http://127.0.0.1:3000/", timeout=1.0)
                        if be_ok and fe_ok:
                            break
                        time.sleep(0.5)
                finally:
                    stream_active.clear()

                if be_ok:
                    log("Backend is healthy at http://127.0.0.1:8000/api/health", "ok")
                else:
                    log("Backend did not respond to health check yet on port 8000.", "warn")

                if fe_ok:
                    log("Frontend is healthy at http://localhost:3000", "ok")
                else:
                    log("Frontend did not respond to health check yet on port 3000.", "warn")

                finish(be_ok and fe_ok, "Local Environment Launched (Click 'App (:3000)' tab to view)")
                return

            # 4b. Pre Deployment Checks
            if action == "pre_deploy_checks":
                log("=== Pre Deployment Checks ===", "heading")
                results: list[tuple[str, bool, str]] = []

                log("\n[1/3] Checking dbmate migration structure (deploy/migrations/*.sql) ...", "heading")
                dbmate_ok, dbmate_errs = validate_dbmate_migrations(log)
                results.append(("dbmate migrations", dbmate_ok, f"{len(dbmate_errs)} error(s)" if not dbmate_ok else "all valid"))

                def _run_check_cmd(label: str, cmd: list[str], cwd: Path) -> bool:
                    log(f"\n> {' '.join(cmd)}")
                    proc = subprocess.Popen(
                        cmd,
                        cwd=str(cwd),
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        bufsize=1,
                        **_silent_subprocess_kwargs(),
                    )
                    set_active_proc(proc)
                    try:
                        if proc.stdout:
                            for line in proc.stdout:
                                cleaned = line.rstrip("\r\n")
                                if cleaned:
                                    log(cleaned)
                        proc.wait()
                        ok = proc.returncode == 0
                        log(f"{label}: {'PASS' if ok else f'FAIL (exit {proc.returncode})'}", "ok" if ok else "error")
                        return ok
                    finally:
                        set_active_proc(None)

                log("\n[2/3] Running backend regression tests (pytest -m 'not live') ...", "heading")
                pytest_ok = _run_check_cmd(
                    "Backend pytest",
                    [str(PYTHON), "-m", "pytest", "-m", "not live", "-q"],
                    REPO_ROOT,
                )
                results.append(("Backend pytest", pytest_ok, "exit 0" if pytest_ok else "failed"))

                log("\n[3/3] Running frontend type check (tsc --noEmit) ...", "heading")
                tsc_bin = REPO_ROOT / "frontend" / "pifitness" / "node_modules" / ".bin" / ("tsc.cmd" if os.name == "nt" else "tsc")
                if tsc_bin.is_file():
                    tsc_ok = _run_check_cmd(
                        "Frontend type check",
                        [str(tsc_bin), "--noEmit", "-p", str(REPO_ROOT / "frontend" / "pifitness" / "tsconfig.json")],
                        REPO_ROOT,
                    )
                    results.append(("Frontend tsc", tsc_ok, "exit 0" if tsc_ok else "failed"))
                else:
                    log(f"tsc binary not found at {tsc_bin}", "warn")
                    results.append(("Frontend tsc", False, "tsc not found"))

                log("\n=== Pre Deployment Summary ===", "heading")
                all_ok = True
                for name, ok, detail in results:
                    log(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}", "ok" if ok else "error")
                    if not ok:
                        all_ok = False
                finish(all_ok, "All Pre Deployment checks passed" if all_ok else "Pre Deployment checks failed — see logs above")
                return

            # 5. Migrate to Test
            if action in ("migrate_to_test", "launch_bootstrapper_dev", "launch_bootstrapper"):
                log("Running PiFitness Migration to Test (Pi test environment)...", "heading")
                cmd = [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(BOOTSTRAP_PS1),
                    "-Environment",
                    "test",
                ]
                self._run_streaming_cmd(cmd, log, finish)
                return

            # 6. Migrate to PRD
            if action in ("migrate_to_prd", "launch_bootstrapper_prd"):
                log("Running PiFitness Migration to PRD (Pi production environment)...", "heading")
                cmd = [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(BOOTSTRAP_PS1),
                    "-Environment",
                    "prd",
                ]
                self._run_streaming_cmd(cmd, log, finish)
                return

            # Create Taskbar / Desktop Shortcut Helper
            if action in ("create_taskbar_shortcut", "create_shortcut"):
                log("Creating Desktop & Taskbar Shortcut...", "heading")
                ps_script = REPO_ROOT / "tools" / "create-devhub-shortcut.ps1"
                cmd = [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(ps_script),
                ]
                self._run_streaming_cmd(cmd, log, finish)
                return

            # 7. Merge to Main & Launch Bootstrapper
            if action in ("merge_to_prd", "merge_to_main"):
                log("=== Merge to Main & Deploy Sequence ===", "heading")
                git_steps = [
                    ("git checkout main", ["git", "checkout", "main"]),
                    ("git pull origin main", ["git", "pull", "origin", "main"]),
                    (
                        "git merge --no-ff feature-test",
                        ["git", "merge", "--no-ff", "feature-test", "-m", "Merge branch 'feature-test' into main"],
                    ),
                    ("git push origin main", ["git", "push", "origin", "main"]),
                    ("git checkout feature-test", ["git", "checkout", "feature-test"]),
                ]

                success = True
                for desc, cmd in git_steps:
                    log(f"> {desc} ...")
                    proc = subprocess.run(
                        cmd,
                        cwd=str(REPO_ROOT),
                        capture_output=True,
                        text=True,
                        **_silent_subprocess_kwargs(),
                    )
                    if proc.stdout.strip():
                        for line in proc.stdout.splitlines():
                            log(f"  {line}")
                    if proc.stderr.strip():
                        for line in proc.stderr.splitlines():
                            log(f"  {line}", "warn" if proc.returncode == 0 else "error")

                    if proc.returncode != 0:
                        log(f"FAILED: {desc} exited with code {proc.returncode}. Aborting.", "error")
                        success = False
                        break

                if not success:
                    finish(False, "Git merge sequence failed. Check logs above.")
                    return

                log("Git merge to main completed successfully!", "ok")
                log("Now running Bootstrapper for PRD...")
                cmd = [
                    "powershell.exe",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(BOOTSTRAP_PS1),
                    "-Environment",
                    "prd",
                ]
                self._run_streaming_cmd(cmd, log, finish)
                return

            # 8. Complete Feature
            if action == "complete_feature":
                log("=== Complete Feature Workflow ===", "heading")
                log("Step 1: Moving active feature files to zz_feature_archive/ ...")
                try:
                    moved = archive_feature_files()
                    if moved:
                        for item in moved:
                            log(f"  Archived: {item}", "ok")
                    else:
                        log("  No active feature files found to archive.", "warn")
                except Exception as e:
                    log(f"Failed to archive files: {e}", "error")
                    finish(False, f"Archiving failed: {e}")
                    return

                log("\nStep 2: Clearing files in .features/design_reference/ ...")
                try:
                    deleted = clear_design_reference_files()
                    if deleted:
                        for item in deleted:
                            log(f"  Deleted: {item}", "ok")
                    else:
                        log("  No design reference files found to delete.", "warn")
                except Exception as e:
                    log(f"Failed to clear design_reference files: {e}", "error")
                    finish(False, f"Clearing design_reference failed: {e}")
                    return

                log("\nStep 3: Refreshing DEV environment (tools/refresh_dev.ps1) ...", "heading")
                cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(REFRESH_DEV_PS1)]
                self._run_streaming_cmd(cmd, log, finish)
                return

            log(f"Unknown action: {action}", "error")
            finish(False, f"Unknown action: {action}")
        except Exception as e:
            log(f"Unexpected error executing action '{action}': {e}", "error")
            finish(False, f"Action failed: {e}")

    def _run_streaming_cmd(self, cmd: list[str], log_fn, finish_fn) -> None:
        """Run a command, stream stdout/stderr via SSE, and keep stdin open for interactive input."""
        proc = None
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=str(REPO_ROOT),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                **_silent_subprocess_kwargs(),
            )
            set_active_proc(proc)

            if proc.stdout:
                for line in proc.stdout:
                    cleaned = line.rstrip("\r\n")
                    if cleaned:
                        log_fn(cleaned)

            proc.wait()
            if proc.returncode == 0:
                log_fn("Command succeeded with exit code 0.", "ok")
                finish_fn(True, "Command completed successfully")
            else:
                log_fn(f"Command failed with exit code {proc.returncode}.", "error")
                finish_fn(False, f"Command failed (exit code {proc.returncode})")
        except Exception as e:
            log_fn(f"Exception running command: {e}", "error")
            finish_fn(False, str(e))
        finally:
            set_active_proc(None)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=8760, help="Port to listen on (default: 8760).")
    parser.add_argument("--no-browser", action="store_true", help="Do not open a browser window.")
    args = parser.parse_args()

    if not HTML_PATH.is_file():
        raise SystemExit(f"Missing {HTML_PATH.name} next to this script.")

    port = args.port
    server = None
    for attempt_port in range(port, port + 10):
        try:
            server = ThreadingHTTPServer(("127.0.0.1", attempt_port), DevHubHandler)
            port = attempt_port
            break
        except OSError:
            continue

    if not server:
        raise SystemExit(f"Could not bind to any port in range {port}-{port+9}.")

    url = f"http://127.0.0.1:{port}/"
    print(f"PiFitness DevHub running at: {url}")
    print(f"  - Dashboard:    {url}")
    print(f"  - Request Form: {url}request")
    print(f"  - UAT Form:     {url}uat")
    print("Press Ctrl+C to stop.")

    if not args.no_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nDevHub stopped.")


if __name__ == "__main__":
    main()
