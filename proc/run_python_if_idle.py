"""
Runs `new_file.py` only if no other Python process (besides this wrapper)
is currently running.

- Excludes this wrapper's own PID.
- Excludes the parent process if it's also Python (Task Scheduler's launcher).
- Waits for the launched child to finish, so overlapping cron runs are
  detected correctly next time.
"""
import os
import sys
import time
import subprocess
from datetime import datetime

try:
    import psutil
except ImportError:
    sys.exit("psutil missing: python -m pip install psutil")

HERE = os.path.dirname(os.path.abspath(__file__))
TARGET = os.path.join(HERE, "new_file.py")
PYTHON = sys.executable  # same interpreter that runs this wrapper (the venv)
LOG = os.path.join(HERE, "run_if_python_idle.log")

# Processes we never count as "another Python job"
EXCLUDE_NAMES = {"pythonw.exe"}


def log(msg):
    line = f"[{datetime.now().isoformat(timespec='seconds')}] {msg}"
    print(line)
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def other_python_pids():
    me = os.getpid()
    parent = os.getppid()
    pids = []
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            pid = proc.info["pid"]
            if pid in (me, parent):
                continue
            name = (proc.info["name"] or "").lower()
            if name in EXCLUDE_NAMES:
                continue
            if "python" in name or name in ("py.exe", "pyw.exe"):
                cmd = " ".join(proc.info["cmdline"] or [])
                # ignore processes that are just this same wrapper re-invoked
                if "run_if_python_idle.py" in cmd:
                    continue
                pids.append((pid, cmd))
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return pids


def main():
    if not os.path.isfile(TARGET):
        log(f"target not found: {TARGET}")
        sys.exit(1)

    running = other_python_pids()
    if running:
        log(f"{len(running)} other python process(es) running; skip launch.")
        for pid, cmd in running:
            log(f"  PID {pid}: {cmd[:120]}")
        return 0

    log(f"no other python processes; launching {TARGET}")
    try:
        proc = subprocess.Popen(
            [PYTHON, TARGET],
            cwd=HERE,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )
    except Exception as e:
        log(f"launch failed: {e}")
        return 1

    log(f"launched PID {proc.pid}; waiting for it to finish...")
    try:
        rc = proc.wait(timeout=3600)  # 1h max per run
        log(f"child exited rc={rc}")
    except subprocess.TimeoutExpired:
        log("child still running after 1h; leaving it (cron will skip next run)")
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())