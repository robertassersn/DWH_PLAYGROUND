import importlib
import sys


def test_importing_old_script_runs_nothing():
    """dlt imports the run folder's name ("autoplius") as a module; that must not start a pipeline."""
    sys.modules.pop("autoplius", None)
    importlib.import_module("autoplius")
