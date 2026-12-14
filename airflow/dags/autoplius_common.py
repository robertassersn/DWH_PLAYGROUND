"""Shared helpers for the autoplius DAG files (no DAG is defined here)."""
import os
import sys
import tomllib

REPO_DIR = "/opt/airflow/dwh"            # the DWH_PLAYGROUND checkout, read-only
CODE_DIR = f"{REPO_DIR}/bronze/autoplius"
HOST_SECRETS = "/opt/airflow/host_dlt/secrets.toml"
DLT_PROJECT = "/tmp/autoplius_dlt"       # container-only dlt project dir holding the patched secrets

# One slot: every task that sends requests to autoplius.lt takes it, so two loaders never
# share the ~800-request Cloudflare budget. Created with:
#   airflow pools set autoplius_site 1 "autoplius.lt request budget: one loader at a time"
POOL = "autoplius_site"


def _setup():
    """Make the pipeline modules importable and point dlt's Postgres at the Docker host."""
    with open(HOST_SECRETS, "rb") as f:
        secrets = tomllib.load(f)
    creds = secrets["destination"]["postgres"]["credentials"]
    if creds.get("host") in ("localhost", "127.0.0.1"):
        creds["host"] = "host.docker.internal"
    os.makedirs(f"{DLT_PROJECT}/.dlt", exist_ok=True)
    with open(f"{DLT_PROJECT}/.dlt/secrets.toml", "w") as f:
        f.write("[destination.postgres.credentials]\n")
        for key, value in creds.items():
            f.write(f"{key} = {value!r}\n" if isinstance(value, str) else f"{key} = {value}\n")
    os.chdir(DLT_PROJECT)     # dlt reads ./.dlt/secrets.toml from the working directory
    for path in (f"{CODE_DIR}/functions", CODE_DIR):     # helper modules live in functions/
        if path not in sys.path:
            sys.path.insert(0, path)
