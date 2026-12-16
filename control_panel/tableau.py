"""The Tableau workbook and its Hyper extract, as seen from the panel.

Tableau Desktop runs on Windows and the panel in WSL, so "open" hands the
workbook to Windows (`cmd.exe /c start`), which opens it in Tableau.
The panel runs as a systemd user service, whose PATH has no Windows folders,
so cmd.exe is called by its full path when it is not on PATH.
"""

from datetime import datetime
from pathlib import Path
import shutil
import subprocess

WINDOWS_CMD = "/mnt/c/Windows/System32/cmd.exe"


class TableauUnavailable(RuntimeError):
    """The workbook is missing or Windows cannot be reached from here."""


def _file(path: Path) -> dict:
    if not path.is_file():
        return {"path": str(path), "exists": False, "modified_at": None}
    modified = datetime.fromtimestamp(path.stat().st_mtime).astimezone()
    return {"path": str(path), "exists": True, "modified_at": modified.isoformat(timespec="seconds")}


def status(workbooks: dict[str, Path], extract: Path) -> dict:
    return {"workbooks": {name: _file(path) for name, path in workbooks.items()},
            "extract": _file(extract)}


def cmd_exe() -> str:
    return shutil.which("cmd.exe") or WINDOWS_CMD


def open_workbook(workbook: Path, run=subprocess.run, cmd: str | None = None) -> str:
    """Open the workbook in Tableau on Windows; return its Windows path."""
    if not workbook.is_file():
        raise TableauUnavailable(f"Workbook not found: {workbook}")
    try:
        windows_path = run(["wslpath", "-w", str(workbook)], capture_output=True, text=True,
                           check=True, timeout=10).stdout.strip()
        # The empty "" is start's window title, so a quoted path is not taken for it.
        run([cmd or cmd_exe(), "/c", "start", "", windows_path], capture_output=True, text=True,
            check=True, timeout=20, cwd="/mnt/c")
    except (OSError, subprocess.SubprocessError) as error:
        raise TableauUnavailable(
            f"Could not hand the workbook to Windows ({error}). Open it in Tableau: {workbook}"
        ) from None
    return windows_path
