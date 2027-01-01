#!/usr/bin/env python3
"""
PiFitness DevHub — Native Desktop GUI (tkinter, no console).

Reuses all backend workflow, git, Docker, SSH gate, and deployment helpers
from ``tools/workflow/dev_hub.py`` without running a local HTTP server or
opening a browser tab. Launch via ``pythonw.exe`` / ``dev_hub.bat``.
"""

from __future__ import annotations

import os
import queue
import subprocess
import sys
import threading
import time
import tkinter as tk
from pathlib import Path
from tkinter import messagebox, scrolledtext, ttk
import webbrowser

WORKFLOW_DIR = Path(__file__).resolve().parent
if str(WORKFLOW_DIR) not in sys.path:
    sys.path.insert(0, str(WORKFLOW_DIR))

import dev_hub  # noqa: E402


BG = "#0f172a"
PANEL = "#1e293b"
CARD = "#263348"
BORDER = "#334155"
FG = "#e2e8f0"
MUTED = "#94a3b8"
ACCENT = "#38bdf8"
SUCCESS = "#22c55e"
WARN = "#f59e0b"
DANGER = "#ef4444"


class DevHubApp:
    """Native tkinter desktop UI for PiFitness DevHub."""

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("PiFitness DevHub")
        self.root.geometry("1180x760")
        self.root.minsize(920, 600)
        self.root.configure(bg=BG)

        self.ui_queue: queue.Queue[tuple[str, object]] = queue.Queue()
        self.action_buttons: list[tk.Button] = []

        self._build_ui()
        self._refresh_status_async()
        self._update_gate_controls()
        self.root.after(60, self._poll_queue)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

    def _build_ui(self) -> None:
        # Top Header / Status Bar
        header = tk.Frame(self.root, bg=PANEL, bd=0, highlightthickness=1, highlightbackground=BORDER)
        header.pack(fill=tk.X, padx=10, pady=(10, 6))

        title_lbl = tk.Label(
            header,
            text="PiFitness DevHub",
            bg=PANEL,
            fg=FG,
            font=("Segoe UI", 13, "bold"),
            padx=12,
            pady=8,
        )
        title_lbl.pack(side=tk.LEFT)

        self.status_lbl = tk.Label(
            header,
            text="Checking environment...",
            bg=PANEL,
            fg=MUTED,
            font=("Consolas", 9),
            padx=10,
        )
        self.status_lbl.pack(side=tk.LEFT, fill=tk.X, expand=True)

        refresh_btn = tk.Button(
            header,
            text="Refresh Status",
            command=self._refresh_status_async,
            bg=CARD,
            fg=FG,
            activebackground=BORDER,
            activeforeground=FG,
            relief=tk.FLAT,
            padx=10,
            pady=4,
            cursor="hand2",
        )
        refresh_btn.pack(side=tk.RIGHT, padx=10, pady=6)

        # Main split: Sidebar (left) + Console & Controls (right)
        body = tk.Frame(self.root, bg=BG)
        body.pack(fill=tk.BOTH, expand=True, padx=10, pady=(0, 10))

        sidebar = tk.Frame(body, bg=PANEL, width=230, highlightthickness=1, highlightbackground=BORDER)
        sidebar.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 8))
        sidebar.pack_propagate(False)

        tk.Label(
            sidebar,
            text="ACTIONS",
            bg=PANEL,
            fg=MUTED,
            font=("Segoe UI", 9, "bold"),
            anchor="w",
            padx=12,
            pady=8,
        ).pack(fill=tk.X)

        actions = [
            ("Prep Dev Env", lambda: self._start_action("prep_dev_env"), ACCENT),
            ("Launch Local Env", lambda: self._start_action("launch_local_env"), ACCENT),
            ("Open App (:3000)", self._open_local_app, CARD),
            ("Open Request Form", self._open_request_form, CARD),
            ("Open UAT Form", self._open_uat_form, CARD),
            ("Stop Local Services", self._stop_local_services_action, CARD),
            ("Pre Deployment Checks", lambda: self._start_action("pre_deploy_checks"), ACCENT),
            ("Migrate to Test", lambda: self._start_action("migrate_to_test"), ACCENT),
            ("Merge & Deploy PRD", self._confirm_merge_prd, WARN),
            ("Migrate to PRD (Direct)", self._confirm_direct_prd, WARN),
            ("Complete Feature", lambda: self._start_action("complete_feature"), CARD),
            ("Create Shortcut", lambda: self._start_action("create_taskbar_shortcut"), CARD),
        ]

        for label, cmd, accent in actions:
            is_primary = accent in (ACCENT, WARN)
            btn = tk.Button(
                sidebar,
                text=label,
                command=cmd,
                bg=CARD,
                fg=accent if is_primary else FG,
                activebackground=BORDER,
                activeforeground=FG,
                relief=tk.FLAT,
                anchor="w",
                font=("Segoe UI", 10, "bold" if is_primary else "normal"),
                padx=12,
                pady=8,
                cursor="hand2",
            )
            btn.pack(fill=tk.X, padx=8, pady=3)
            if label not in ("Open App (:3000)", "Open Request Form", "Open UAT Form", "Stop Local Services"):
                self.action_buttons.append(btn)

        # Right panel: Gate/Input bar + Log Console
        right = tk.Frame(body, bg=BG)
        right.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        # Gate & Controls bar
        ctrl_bar = tk.Frame(right, bg=PANEL, highlightthickness=1, highlightbackground=BORDER)
        ctrl_bar.pack(fill=tk.X, pady=(0, 6))

        self.gate_banner = tk.Label(
            ctrl_bar,
            text="Idle",
            bg=PANEL,
            fg=MUTED,
            font=("Segoe UI", 9, "bold"),
            padx=10,
            pady=6,
        )
        self.gate_banner.pack(side=tk.LEFT)

        self.go_btn = tk.Button(
            ctrl_bar,
            text="GO",
            command=lambda: self._send_gate("GO"),
            bg="#14532d",
            fg="#bbf7d0",
            activebackground="#166534",
            relief=tk.FLAT,
            font=("Segoe UI", 9, "bold"),
            padx=14,
            pady=4,
            cursor="hand2",
        )
        self.go_btn.pack(side=tk.LEFT, padx=4, pady=5)

        self.nogo_btn = tk.Button(
            ctrl_bar,
            text="NO-GO",
            command=lambda: self._send_gate("NO-GO"),
            bg="#7f1d1d",
            fg="#fecaca",
            activebackground="#991b1b",
            relief=tk.FLAT,
            font=("Segoe UI", 9, "bold"),
            padx=12,
            pady=4,
            cursor="hand2",
        )
        self.nogo_btn.pack(side=tk.LEFT, padx=4, pady=5)

        self.cancel_btn = tk.Button(
            ctrl_bar,
            text="Cancel Action",
            command=self._cancel_action,
            bg=CARD,
            fg=DANGER,
            activebackground=BORDER,
            relief=tk.FLAT,
            font=("Segoe UI", 9),
            padx=10,
            pady=4,
            cursor="hand2",
        )
        self.cancel_btn.pack(side=tk.LEFT, padx=6, pady=5)

        tk.Button(
            ctrl_bar,
            text="Clear",
            command=self._clear_log,
            bg=CARD,
            fg=MUTED,
            activebackground=BORDER,
            relief=tk.FLAT,
            padx=8,
            pady=4,
            cursor="hand2",
        ).pack(side=tk.RIGHT, padx=(4, 10), pady=5)

        tk.Button(
            ctrl_bar,
            text="Copy Log",
            command=self._copy_log,
            bg=CARD,
            fg=MUTED,
            activebackground=BORDER,
            relief=tk.FLAT,
            padx=8,
            pady=4,
            cursor="hand2",
        ).pack(side=tk.RIGHT, padx=4, pady=5)

        # Log viewer
        self.log_text = scrolledtext.ScrolledText(
            right,
            bg="#0b1120",
            fg=FG,
            insertbackground=FG,
            font=("Consolas", 9),
            relief=tk.FLAT,
            wrap=tk.WORD,
            state=tk.DISABLED,
            padx=10,
            pady=8,
        )
        self.log_text.pack(fill=tk.BOTH, expand=True)
        self.log_text.tag_configure("heading", foreground=ACCENT, font=("Consolas", 9, "bold"))
        self.log_text.tag_configure("ok", foreground=SUCCESS)
        self.log_text.tag_configure("warn", foreground=WARN)
        self.log_text.tag_configure("error", foreground=DANGER)
        self.log_text.tag_configure("info", foreground=FG)

        # Stdin input row
        input_row = tk.Frame(right, bg=PANEL, highlightthickness=1, highlightbackground=BORDER)
        input_row.pack(fill=tk.X, pady=(6, 0))
        self.stdin_entry = tk.Entry(
            input_row,
            bg="#0b1120",
            fg=FG,
            insertbackground=FG,
            relief=tk.FLAT,
            font=("Consolas", 9),
        )
        self.stdin_entry.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=8, pady=6)
        self.stdin_entry.bind("<Return>", lambda _e: self._send_stdin())
        tk.Button(
            input_row,
            text="Send Input",
            command=self._send_stdin,
            bg=CARD,
            fg=FG,
            activebackground=BORDER,
            relief=tk.FLAT,
            padx=10,
            pady=4,
            cursor="hand2",
        ).pack(side=tk.RIGHT, padx=8, pady=5)

        self._append_log("PiFitness DevHub ready. Select an action from the sidebar to begin.", "heading")

    # ------------------------------------------------------------------
    # Logging & Queue Polling
    # ------------------------------------------------------------------
    def _append_log(self, line: str, kind: str = "info") -> None:
        tag = kind if kind in ("heading", "ok", "warn", "error", "info") else "info"
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.insert(tk.END, line + "\n", tag)
        self.log_text.see(tk.END)
        self.log_text.configure(state=tk.DISABLED)

    def _clear_log(self) -> None:
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.delete("1.0", tk.END)
        self.log_text.configure(state=tk.DISABLED)

    def _copy_log(self) -> None:
        content = self.log_text.get("1.0", tk.END)
        self.root.clipboard_clear()
        self.root.clipboard_append(content)
        self._append_log("[DevHub] Log copied to clipboard.", "ok")

    def _poll_queue(self) -> None:
        try:
            while True:
                kind, payload = self.ui_queue.get_nowait()
                if kind == "log":
                    msg, level = payload  # type: ignore[misc]
                    self._append_log(msg, level)
                    if "DEVHUB_PROMPT:gonogo" in msg:
                        self._update_gate_controls()
                elif kind == "status":
                    self.status_lbl.configure(text=str(payload))
                elif kind == "done":
                    success, msg = payload  # type: ignore[misc]
                    self._append_log(f"[Result] {msg}", "ok" if success else "error")
                    self._set_running_ui(False)
                    self._update_gate_controls()
                    self._refresh_status_async()
        except queue.Empty:
            pass
        self.root.after(60, self._poll_queue)

    # ------------------------------------------------------------------
    # Status & Gate Controls
    # ------------------------------------------------------------------
    def _refresh_status_async(self) -> None:
        def _worker() -> None:
            branch = dev_hub.get_git_branch()
            db = dev_hub.get_docker_dev_db_status()
            be = "up" if dev_hub.is_port_open(8000) else "down"
            fe = "up" if dev_hub.is_port_open(3000) else "down"
            feats = dev_hub.get_active_features()
            active_names = ", ".join(f["id"] for f in feats.get("active", [])) or "none"
            text = f"branch: {branch}  |  dev-db: {db}  |  api:8000 {be}  |  web:3000 {fe}  |  active: {active_names}"
            self.ui_queue.put(("status", text))

        threading.Thread(target=_worker, daemon=True).start()

    def _set_running_ui(self, running: bool, label: str = "") -> None:
        state = tk.DISABLED if running else tk.NORMAL
        for btn in self.action_buttons:
            btn.configure(state=state)
        self.cancel_btn.configure(state=tk.NORMAL if running else tk.DISABLED)
        if running:
            self.gate_banner.configure(text=f"Running: {label}", fg=ACCENT)
        else:
            self.gate_banner.configure(text="Idle", fg=MUTED)

    def _update_gate_controls(self) -> None:
        status = dev_hub.get_action_status()
        persisted = dev_hub._load_persisted_gate_run_dir()
        has_gate = bool(status.get("gate_pending") or persisted)
        gate_state = tk.NORMAL if has_gate else tk.DISABLED
        self.go_btn.configure(state=gate_state)
        self.nogo_btn.configure(state=gate_state)
        if has_gate:
            self.gate_banner.configure(text="MANUAL GATE WAITING: Choose GO or NO-GO", fg=WARN)

    # ------------------------------------------------------------------
    # Actions
    # ------------------------------------------------------------------
    def _open_local_app(self) -> None:
        webbrowser.open("http://localhost:3000")

    def _open_devhub_form(self, path: str, label: str) -> None:
        def _worker() -> None:
            url = f"http://localhost:8760{path}"
            if not dev_hub.is_port_open(8760):
                self.ui_queue.put(("log", (f"Starting DevHub web server on :8760 for {label}...", "info")))
                proc = subprocess.Popen(
                    [str(dev_hub.PYTHON), str(dev_hub.REPO_ROOT / "tools" / "workflow" / "dev_hub.py"), "--no-browser"],
                    cwd=str(dev_hub.REPO_ROOT),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    **dev_hub._silent_subprocess_kwargs(),
                )
                dev_hub.BACKGROUND_PROCS.append(proc)
                for _ in range(20):
                    if dev_hub.is_http_healthy(f"http://127.0.0.1:8760{path}", timeout=1.0):
                        break
                    time.sleep(0.25)
            webbrowser.open(url)
            self.ui_queue.put(("log", (f"Opened {label} at {url}", "ok")))

        threading.Thread(target=_worker, daemon=True).start()

    def _open_request_form(self) -> None:
        self._open_devhub_form("/request", "Request Form")

    def _open_uat_form(self) -> None:
        self._open_devhub_form("/uat", "UAT Form")

    def _confirm_merge_prd(self) -> None:
        if messagebox.askyesno(
            "Confirm Merge & Deploy PRD",
            "Merge 'feature-test' into 'main', push origin/main, and deploy to PRD?",
        ):
            self._start_action("merge_to_prd")

    def _confirm_direct_prd(self) -> None:
        if messagebox.askyesno(
            "Confirm Direct PRD Deploy",
            "Run PRD bootstrapper directly from current origin/main?",
        ):
            self._start_action("migrate_to_prd")

    def _stop_local_services_action(self) -> None:
        def _worker() -> None:
            self.ui_queue.put(("log", ("Stopping local services on :8000 / :3000...", "heading")))
            dev_hub.stop_local_services((8000, 3000), lambda m, k="info": self.ui_queue.put(("log", (m, k))))
            self._refresh_status_async()

        threading.Thread(target=_worker, daemon=True).start()

    def _send_gate(self, answer: str) -> None:
        def _worker() -> None:
            ok, method, err = dev_hub.deliver_gate_decision(answer)
            if ok:
                self.ui_queue.put(("log", (f"[DevHub] Sent gate answer: {answer} (via {method})", "ok")))
            else:
                self.ui_queue.put(("log", (f"[DevHub] Could not send gate answer: {err}", "error")))
            self.root.after(0, self._update_gate_controls)

        threading.Thread(target=_worker, daemon=True).start()

    def _send_stdin(self) -> None:
        txt = self.stdin_entry.get()
        if not txt:
            return
        self.stdin_entry.delete(0, tk.END)
        if dev_hub.write_active_proc_stdin(txt + "\n"):
            self._append_log(f"> {txt}", "info")
        else:
            self._append_log("[DevHub] No active process to receive input.", "warn")

    def _cancel_action(self) -> None:
        res = dev_hub.cancel_active_action()
        self._append_log(f"[DevHub] Action cancelled (PID: {res.get('killed_pid')}).", "warn")
        self._set_running_ui(False)
        self._update_gate_controls()

    def _start_action(self, action: str) -> None:
        claimed, running_name = dev_hub.try_start_action(action)
        if not claimed:
            self._append_log(f"[DevHub] Action '{running_name}' is already running.", "warn")
            return

        self._set_running_ui(True, action)
        self._append_log(f"\n[{time.strftime('%I:%M:%S %p')}] Triggering action: {action}", "heading")

        def log_fn(msg: str, kind: str = "info") -> None:
            if "DEVHUB_PROMPT:gonogo" in msg:
                marker = "DEVHUB_PROMPT:gonogo:"
                run_dir = msg.split(marker, 1)[1].strip() or None if marker in msg else None
                dev_hub.set_gate_state(True, run_dir)
            self.ui_queue.put(("log", (msg, kind)))

        def _run_cmd(cmd: list[str]) -> tuple[bool, str]:
            proc = subprocess.Popen(
                cmd,
                cwd=str(dev_hub.REPO_ROOT),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                **dev_hub._silent_subprocess_kwargs(),
            )
            dev_hub.set_active_proc(proc)
            if proc.stdout:
                for line in proc.stdout:
                    cleaned = line.rstrip("\r\n")
                    if cleaned:
                        log_fn(cleaned)
            proc.wait()
            dev_hub.set_active_proc(None)
            if proc.returncode == 0:
                log_fn("Command succeeded with exit code 0.", "ok")
                return True, "Command completed successfully"
            log_fn(f"Command failed with exit code {proc.returncode}.", "error")
            return False, f"Command failed (exit code {proc.returncode})"

        def _worker() -> None:
            ok, msg = False, "Unknown error"
            try:
                if action == "prep_dev_env":
                    log_fn("Running tools/refresh_dev.ps1 ...", "heading")
                    ok, msg = _run_cmd(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(dev_hub.REFRESH_DEV_PS1)])
                elif action == "pre_deploy_checks":
                    log_fn("=== Pre Deployment Checks ===", "heading")
                    results: list[tuple[str, bool, str]] = []

                    log_fn("\n[1/3] Checking dbmate migration structure (deploy/migrations/*.sql) ...", "heading")
                    dbmate_ok, dbmate_errs = dev_hub.validate_dbmate_migrations(log_fn)
                    results.append(("dbmate migrations", dbmate_ok, f"{len(dbmate_errs)} error(s)" if not dbmate_ok else "all valid"))

                    log_fn("\n[2/3] Running backend regression tests (pytest -m 'not live') ...", "heading")
                    pytest_ok, _ = _run_cmd([str(dev_hub.PYTHON), "-m", "pytest", "-m", "not live", "-q"])
                    results.append(("Backend pytest", pytest_ok, "exit 0" if pytest_ok else "failed"))

                    log_fn("\n[3/3] Running frontend type check (tsc --noEmit) ...", "heading")
                    tsc_bin = dev_hub.REPO_ROOT / "frontend" / "pifitness" / "node_modules" / ".bin" / ("tsc.cmd" if os.name == "nt" else "tsc")
                    if tsc_bin.is_file():
                        tsc_ok, _ = _run_cmd([str(tsc_bin), "--noEmit", "-p", str(dev_hub.REPO_ROOT / "frontend" / "pifitness" / "tsconfig.json")])
                        results.append(("Frontend tsc", tsc_ok, "exit 0" if tsc_ok else "failed"))
                    else:
                        log_fn(f"tsc binary not found at {tsc_bin}", "warn")
                        results.append(("Frontend tsc", False, "tsc not found"))

                    log_fn("\n=== Pre Deployment Summary ===", "heading")
                    ok = True
                    for name, passed, detail in results:
                        log_fn(f"  [{'PASS' if passed else 'FAIL'}] {name}: {detail}", "ok" if passed else "error")
                        if not passed:
                            ok = False
                    msg = "All Pre Deployment checks passed" if ok else "Pre Deployment checks failed — see logs above"
                elif action == "migrate_to_test":
                    log_fn("Running PiFitness Migration to Test (Pi test environment)...", "heading")
                    ok, msg = _run_cmd(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(dev_hub.BOOTSTRAP_PS1), "-Environment", "test"])
                elif action == "migrate_to_prd":
                    log_fn("Running PiFitness Migration to PRD (Pi production environment)...", "heading")
                    ok, msg = _run_cmd(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(dev_hub.BOOTSTRAP_PS1), "-Environment", "prd"])
                elif action == "create_taskbar_shortcut":
                    ps_script = dev_hub.REPO_ROOT / "tools" / "create-devhub-shortcut.ps1"
                    ok, msg = _run_cmd(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(ps_script)])
                elif action == "complete_feature":
                    log_fn("Archiving active feature files...", "heading")
                    moved = dev_hub.archive_feature_files()
                    for item in moved:
                        log_fn(f"  Archived: {item}", "ok")
                    log_fn("Clearing files in .features/design_reference/...", "heading")
                    deleted = dev_hub.clear_design_reference_files()
                    if deleted:
                        for item in deleted:
                            log_fn(f"  Deleted: {item}", "ok")
                    else:
                        log_fn("  No design reference files found to delete.", "warn")
                    ok, msg = _run_cmd(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(dev_hub.REFRESH_DEV_PS1)])
                elif action == "merge_to_prd":
                    git_steps = [
                        ("git checkout main", ["git", "checkout", "main"]),
                        ("git pull origin main", ["git", "pull", "origin", "main"]),
                        ("git merge --no-ff feature-test", ["git", "merge", "--no-ff", "feature-test", "-m", "Merge branch 'feature-test' into main"]),
                        ("git push origin main", ["git", "push", "origin", "main"]),
                        ("git checkout feature-test", ["git", "checkout", "feature-test"]),
                    ]
                    git_ok = True
                    for desc, cmd in git_steps:
                        log_fn(f"> {desc} ...")
                        res = subprocess.run(cmd, cwd=str(dev_hub.REPO_ROOT), capture_output=True, text=True, **dev_hub._silent_subprocess_kwargs())
                        for line in (res.stdout or "").splitlines():
                            log_fn(f"  {line}")
                        for line in (res.stderr or "").splitlines():
                            log_fn(f"  {line}", "warn" if res.returncode == 0 else "error")
                        if res.returncode != 0:
                            git_ok = False
                            ok, msg = False, f"{desc} failed (exit {res.returncode})"
                            break
                    if git_ok:
                        log_fn("Git merge to main completed! Running PRD bootstrapper...", "ok")
                        ok, msg = _run_cmd(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(dev_hub.BOOTSTRAP_PS1), "-Environment", "prd"])
                elif action == "launch_local_env":
                    log_fn("Checking local DEV database migrations...")
                    mig_ok, _ = dev_hub.apply_local_dev_migrations(log_fn)
                    if not mig_ok:
                        log_fn("Continuing launch despite migration warning.", "warn")
                    if dev_hub.is_port_open(8000) or dev_hub.is_port_open(3000) or any(p.poll() is None for p in dev_hub.BACKGROUND_PROCS):
                        dev_hub.stop_local_services((8000, 3000), log_fn)
                    be_proc = subprocess.Popen(
                        [str(dev_hub.PYTHON), "-m", "uvicorn", "main:app", "--reload"],
                        cwd=str(dev_hub.REPO_ROOT / "backend"),
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        bufsize=1,
                        **dev_hub._silent_subprocess_kwargs(),
                    )
                    dev_hub.BACKGROUND_PROCS.append(be_proc)
                    log_fn(f"Backend spawned (PID: {be_proc.pid}).", "ok")

                    fe_cmd = ["cmd.exe", "/c", "npm run dev"] if os.name == "nt" else ["npm", "run", "dev"]
                    fe_proc = subprocess.Popen(
                        fe_cmd,
                        cwd=str(dev_hub.REPO_ROOT / "frontend" / "pifitness"),
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        bufsize=1,
                        **dev_hub._silent_subprocess_kwargs(),
                    )
                    dev_hub.BACKGROUND_PROCS.append(fe_proc)
                    log_fn(f"Frontend spawned (PID: {fe_proc.pid}).", "ok")

                    be_ok = fe_ok = False
                    for _ in range(20):
                        be_ok = be_ok or dev_hub.is_http_healthy("http://127.0.0.1:8000/api/health", timeout=1.0)
                        fe_ok = fe_ok or dev_hub.is_http_healthy("http://127.0.0.1:3000/", timeout=1.0)
                        if be_ok and fe_ok:
                            break
                        time.sleep(0.5)
                    ok = be_ok and fe_ok
                    msg = "Local Environment Launched" if ok else "Local services started (check health)"
            except Exception as exc:
                log_fn(f"Unexpected error: {exc}", "error")
                ok, msg = False, str(exc)
            finally:
                dev_hub.finish_action_state()
                self.ui_queue.put(("done", (ok, msg)))

        threading.Thread(target=_worker, daemon=True).start()

    def _on_close(self) -> None:
        dev_hub.cancel_active_action()
        dev_hub.cleanup_background_procs()
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    DevHubApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
