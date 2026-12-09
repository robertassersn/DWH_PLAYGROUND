"""Tiny HTTP front-end that lets the Airflow container trigger
proc/run_python_if_idle.py on the Windows host.

Why this exists
---------------
Airflow runs in a Linux container and cannot execute a Windows .exe or open a
visible Chrome window. So the DAG POSTs to this listener; the listener
invokes the wrapper locally, which in turn decides whether to launch
new_file.py based on whether another Python process is already running.

Endpoints
---------
POST /run    -> runs run_python_if_idle.py --target new_file.py --log ...
                returns JSON {"rc": int, "stdout": str, "stderr": str}
POST /run_raw -> runs an arbitrary command specified in the JSON body:
                {"args": ["c:\\path\\python.exe", "script.py", "--flag"]}
                Use this sparingly; /run is the intended entry point.
GET  /health -> liveness probe, returns {"ok": true}

Run it
------
    & 'c:\\Users\\sersn\\Documents\\py_venv\\Scripts\\python.exe' ^
        'c:\\Users\\sersn\\Documents\\GitHub\\DWH_PLAYGROUND\\proc\\host_runner.py'

Keep the window open, or register it as a Windows service (NSSM, WinSW).
Binds 0.0.0.0 so the Docker host gateway can reach it. Port 8765.

Security
--------
No auth. Intended for localhost / Docker-host-gateway traffic only. Do NOT
expose port 8765 on a public network. If you need to expose it beyond the
host gateway, put a token in the header and check it here.
"""
import json
import os
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
PYTHON = sys.executable
WRAPPER = os.path.join(HERE, "run_python_if_idle.py")
TARGET = os.path.join(HERE, "new_file.py")
LOG = os.path.join(HERE, "run_python_if_idle.log")
HOST = "0.0.0.0"
PORT = 8765
SUBPROCESS_TIMEOUT = 600  # seconds; matches the DAG task timeout


def _json_response(handler, code, payload):
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    handler.send_response(code)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


class Handler(BaseHTTPRequestHandler):
    server_version = "host_runner/1.0"

    # --- GET -------------------------------------------------------------
    def do_GET(self):
        if self.path == "/health":
            _json_response(self, 200, {"ok": True})
            return
        _json_response(self, 404, {"error": f"unknown GET path {self.path!r}"})

    # --- POST ------------------------------------------------------------
    def do_POST(self):
        if self.path == "/run":
            self._handle_run()
        elif self.path == "/run_raw":
            self._handle_run_raw()
        else:
            _json_response(self, 404, {"error": f"unknown POST path {self.path!r}"})

    def _read_json_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode("utf-8") or "{}")
        except json.JSONDecodeError as e:
            return {"__parse_error__": str(e)}

    def _handle_run(self):
        if not os.path.isfile(WRAPPER):
            _json_response(self, 500, {
                "error": "wrapper not found",
                "path": WRAPPER,
            })
            return
        if not os.path.isfile(TARGET):
            _json_response(self, 500, {
                "error": "target not found",
                "path": TARGET,
            })
            return

        try:
            proc = subprocess.run(
                [PYTHON, WRAPPER, "--target", TARGET, "--log", LOG],
                cwd=HERE,
                capture_output=True,
                text=True,
                timeout=SUBPROCESS_TIMEOUT,
            )
        except subprocess.TimeoutExpired as e:
            _json_response(self, 504, {
                "error": "wrapper timed out",
                "timeout_seconds": SUBPROCESS_TIMEOUT,
                "stdout": (e.stdout or "")[-4000:] if isinstance(e.stdout, str) else "",
                "stderr": (e.stderr or "")[-4000:] if isinstance(e.stderr, str) else "",
            })
            return
        except Exception as e:
            _json_response(self, 500, {"error": f"{type(e).__name__}: {e}"})
            return

        code = 200 if proc.returncode == 0 else 500
        _json_response(self, code, {
            "rc": proc.returncode,
            "stdout": (proc.stdout or "")[-4000:],
            "stderr": (proc.stderr or "")[-4000:],
        })

    def _handle_run_raw(self):
        body = self._read_json_body()
        if "__parse_error__" in body:
            _json_response(self, 400, {"error": body["__parse_error__"]})
            return
        args = body.get("args")
        if not isinstance(args, list) or not args or not all(isinstance(a, str) for a in args):
            _json_response(self, 400, {
                "error": "body must be JSON like {\"args\": [\"exe\", \"arg1\", ...]}"
            })
            return
        try:
            proc = subprocess.run(
                args,
                cwd=HERE,
                capture_output=True,
                text=True,
                timeout=SUBPROCESS_TIMEOUT,
            )
            code = 200 if proc.returncode == 0 else 500
            _json_response(self, code, {
                "rc": proc.returncode,
                "stdout": (proc.stdout or "")[-4000:],
                "stderr": (proc.stderr or "")[-4000:],
            })
        except Exception as e:
            _json_response(self, 500, {"error": f"{type(e).__name__}: {e}"})

    # Quieter access log: one line per request, still useful for debugging.
    def log_message(self, fmt, *args):
        sys.stderr.write(
            "%s - - [%s] %s\n"
            % (self.address_string(), self.log_date_time_string(), fmt % args)
        )


def main():
    for required in (WRAPPER, TARGET):
        if not os.path.isfile(required):
            sys.exit(f"required file missing: {required}")
    print(f"host_runner listening on http://{HOST}:{PORT}/run")
    print(f"  wrapper : {WRAPPER}")
    print(f"  target  : {TARGET}")
    print(f"  log     : {LOG}")
    print(f"  python  : {PYTHON}")
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nshutting down")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()