"""Open autoplius.lt in a dedicated Chrome window every 4 minutes.

Strategy:
  - The script uses a SEPARATE profile directory (CHROME_DEBUG_PROFILE),
    so the Chrome it launches is completely independent of your normal
    Chrome (which uses the default profile).
  - Each tick: kill only the Chrome processes that belong to that profile,
    then launch a fresh Chrome with that profile.
  - Your normal Chrome windows are never touched — they're on a different
    profile and the script filters by command line.

Stop with Ctrl+C.
"""
import os
import subprocess
import time
from datetime import datetime

try:
    import psutil
except ImportError:
    raise SystemExit("psutil missing: python -m pip install psutil")

URL = "https://www.autoplius.lt/"
INTERVAL_SECONDS = 2 * 60

# Dedicated profile — separate from your normal Chrome. This is what makes
# it safe to kill: we only kill Chrome processes whose cmdline mentions it.
CHROME_PROFILE_DIR = r"C:\chrome-autoplius-profile"

CHROME_CANDIDATES = [
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
]


def find_chrome():
    for path in CHROME_CANDIDATES:
        if os.path.isfile(path):
            return path
    raise SystemExit("Chrome not found. Edit CHROME_CANDIDATES.")


def kill_dedicated_chrome():
    """Kill only Chrome processes launched with our dedicated profile.

    We filter by --user-data-dir in the command line, so your normal
    Chrome windows (default profile) are never touched.
    """
    killed = []
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            name = (proc.info["name"] or "").lower()
            if "chrome" not in name:
                continue
            cmdline = " ".join(proc.info["cmdline"] or [])
            if CHROME_PROFILE_DIR.lower() in cmdline.lower():
                proc.kill()
                killed.append(proc.info["pid"])
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    if killed:
        print(f"  killed {len(killed)} dedicated-chrome process(es): {killed}")
        time.sleep(1)   # let file handles release


def launch_dedicated_chrome():
    chrome = find_chrome()
    os.makedirs(CHROME_PROFILE_DIR, exist_ok=True)
    subprocess.Popen([
        chrome,
        f"--user-data-dir={CHROME_PROFILE_DIR}",
        "--no-first-run",
        "--no-default-browser-check",
        "--new-window",
        URL,
    ])
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] launched dedicated chrome -> {URL}")


def main():
    print(f"Opening {URL} every {INTERVAL_SECONDS // 60} minutes")
    print(f"Using dedicated profile: {CHROME_PROFILE_DIR}")
    print("Your normal Chrome windows are not affected.")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] restarting dedicated chrome")
            kill_dedicated_chrome()
            launch_dedicated_chrome()
            print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] sleeping {INTERVAL_SECONDS // 60} minutes...")
            time.sleep(INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("\nStopped by user.")
        # Optional: clean up the dedicated window on exit.
        # Leave it commented if you want to inspect the final state.
        # kill_dedicated_chrome()


if __name__ == "__main__":
    main()