"""Open autoplius.lt in a dedicated Chrome window and reload it every 2 minutes.

Strategy:
  - Launch a dedicated Chrome ONCE with a separate profile and a debugging port.
  - Every tick: connect over CDP and reload the autoplius.lt tab.
  - If the debug port is dead (Chrome closed), relaunch it.
  - No new window is created per tick, so focus is never stolen.
"""
import os
import subprocess
import time
import json
import urllib.request
from datetime import datetime

try:
    import websocket  # pip install websocket-client
except ImportError:
    raise SystemExit("websocket-client missing: python -m pip install websocket-client")

URL = "https://www.autoplius.lt/"
INTERVAL_SECONDS = 2 * 60
CHROME_PROFILE_DIR = r"C:\chrome-autoplius-profile"
PORT = 9222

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


def debug_port_up():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/json/version", timeout=2) as r:
            r.read()
        return True
    except Exception:
        return False


def launch_chrome():
    chrome = find_chrome()
    os.makedirs(CHROME_PROFILE_DIR, exist_ok=True)
    subprocess.Popen([
        chrome,
        f"--user-data-dir={CHROME_PROFILE_DIR}",
        f"--remote-debugging-port={PORT}",
        "--remote-allow-origins=*",
        "--no-first-run",
        "--no-default-browser-check",
        "--new-window",
        URL,
    ])
    print(f"[{datetime.now():%H:%M:%S}] launched chrome")

    # Poll for the debug port instead of a blind sleep.
    for _ in range(15):
        time.sleep(1)
        if debug_port_up():
            print(f"[{datetime.now():%H:%M:%S}] debug port up")
            return True
    print(f"[{datetime.now():%H:%M:%S}] WARNING: debug port never came up")
    return False


def get_autoplius_tab():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/json", timeout=3) as r:
            tabs = json.load(r)
    except Exception:
        return None

    pages = [t for t in tabs if t.get("type") == "page"]
    for tab in pages:
        if "autoplius.lt" in tab.get("url", ""):
            return tab
    # Fallback: during startup the URL may still be chrome://newtab.
    return pages[0] if pages else None


def reload_tab():
    tab = get_autoplius_tab()
    if not tab:
        return False

    try:
        ws = websocket.create_connection(tab["webSocketDebuggerUrl"], timeout=5)
        ws.send(json.dumps({
            "id": 1,
            "method": "Page.reload",
            "params": {"ignoreCache": True},
        }))
        # Wait for the matching response so we know it was accepted.
        got_response = False
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                msg = json.loads(ws.recv())
            except Exception:
                break
            if msg.get("id") == 1:
                got_response = True
                break
        ws.close()

        if got_response:
            print(f"[{datetime.now():%H:%M:%S}] reloaded tab")
            return True

        # Fallback: force a fresh navigation to the URL.
        ws = websocket.create_connection(tab["webSocketDebuggerUrl"], timeout=5)
        ws.send(json.dumps({
            "id": 2,
            "method": "Page.navigate",
            "params": {"url": URL},
        }))
        ws.close()
        print(f"[{datetime.now():%H:%M:%S}] navigated tab (fallback)")
        return True
    except Exception as e:
        print(f"[{datetime.now():%H:%M:%S}] reload failed: {e}")
        return False


def main():
    print(f"Reloading {URL} every {INTERVAL_SECONDS // 60} minutes")
    print(f"Profile: {CHROME_PROFILE_DIR}  |  debug port: {PORT}")
    print("Press Ctrl+C to stop.\n")

    launch_chrome()

    try:
        while True:
            print(f"[{datetime.now():%H:%M:%S}] sleeping {INTERVAL_SECONDS // 60} minutes...")
            time.sleep(INTERVAL_SECONDS)

            if not debug_port_up():
                print(f"[{datetime.now():%H:%M:%S}] debug port dead — relaunching chrome")
                launch_chrome()
                continue

            if not reload_tab():
                print(f"[{datetime.now():%H:%M:%S}] reload failed — checking chrome")
                if not debug_port_up():
                    launch_chrome()
    except KeyboardInterrupt:
        print("\nStopped by user.")


if __name__ == "__main__":
    main()