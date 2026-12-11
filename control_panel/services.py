"""Status, restart, and logs of the pipeline's systemd user services."""

from dataclasses import dataclass
import socket
import subprocess


@dataclass(frozen=True)
class Service:
    key: str
    unit: str
    label: str
    port: int
    url: str | None


SERVICES = (
    Service("airflow", "auth-airflow.service", "Airflow", 8080, "http://127.0.0.1:8080"),
    Service("ingestion-api", "auth-ingestion-api.service", "Ingestion API", 8000,
            "http://127.0.0.1:8000/docs"),
    Service("dbt-docs", "auth-dbt-docs.service", "dbt docs", 8081, "http://127.0.0.1:8081"),
    Service("mailpit", "auth-mailpit.service", "Mailpit (test inbox)", 8025,
            "http://127.0.0.1:8025"),
    Service("control-panel", "auth-control-panel.service", "Control panel", 8090, None),
)
TARGET = "card-authorization-pipeline.target"
SHOW_PROPERTIES = ("ActiveState", "SubState", "ActiveEnterTimestamp", "NRestarts", "MainPID")


class UnknownService(KeyError):
    pass


def port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


class ServiceManager:
    """Talks to the user's systemd instance. Only the units listed above are reachable."""

    def __init__(self, run=subprocess.run, probe=port_open, services=SERVICES):
        self._run = run
        self._probe = probe
        self.services = {service.key: service for service in services}

    def _systemctl(self, *args: str, check: bool = True) -> str:
        result = self._run(
            ["systemctl", "--user", *args], capture_output=True, text=True, timeout=20
        )
        if check and result.returncode != 0:
            raise RuntimeError((result.stderr or result.stdout).strip() or "systemctl failed")
        return result.stdout

    def get(self, key: str) -> Service:
        try:
            return self.services[key]
        except KeyError:
            raise UnknownService(key) from None

    def status(self) -> list[dict]:
        rows = []
        for service in self.services.values():
            row = {
                "key": service.key,
                "label": service.label,
                "unit": service.unit,
                "port": service.port,
                "url": service.url,
                "listening": self._probe(service.port),
            }
            try:
                output = self._systemctl(
                    "show", service.unit, "--property=" + ",".join(SHOW_PROPERTIES)
                )
                properties = dict(
                    line.split("=", 1) for line in output.splitlines() if "=" in line
                )
                row.update(
                    active_state=properties.get("ActiveState", "unknown"),
                    sub_state=properties.get("SubState", ""),
                    since=properties.get("ActiveEnterTimestamp") or None,
                    restarts=int(properties.get("NRestarts") or 0),
                )
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                row.update(active_state="unavailable", sub_state=str(error)[:200],
                           since=None, restarts=0)
            rows.append(row)
        return rows

    def restart(self, key: str) -> None:
        # --no-block queues the job and returns, so the panel can restart itself.
        self._systemctl("restart", "--no-block", self.get(key).unit)

    def restart_all(self) -> None:
        self._systemctl("restart", "--no-block", TARGET)

    def logs(self, key: str, lines: int = 80) -> str:
        unit = self.get(key).unit
        result = self._run(
            ["journalctl", "--user", "--unit", unit, "--lines", str(lines), "--no-pager",
             "--output", "short-iso"],
            capture_output=True, text=True, timeout=20,
        )
        return result.stdout or result.stderr
