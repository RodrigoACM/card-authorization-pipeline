"""Panel settings, read from the environment the systemd units share."""

from dataclasses import dataclass
import os
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]

# The panel only ever acts on the development database. Production needs a
# separate, explicit decision and is not reachable from here.
ALLOWED_DATABASE = "autorizacoes_dev"
ALLOWED_CONNECTION_ID = "authorization_pipeline_dev"


class TargetNotAllowed(RuntimeError):
    """The environment points the pipeline at something other than development."""


@dataclass(frozen=True)
class Settings:
    repository: Path
    landing_dir: Path
    ingestion_api_url: str
    database: str
    connection_id: str
    db_host: str
    db_port: int
    db_user: str
    github_url: str
    tableau_url: str | None
    tableau_workbooks: dict[str, Path]
    tableau_extract: Path

    @classmethod
    def from_env(cls, environ=os.environ) -> "Settings":
        repository = Path(environ.get("AUTH_REPOSITORY_DIR", str(REPOSITORY)))
        return cls(
            repository=repository,
            landing_dir=Path(environ.get("AUTH_LANDING_DIR", str(repository / "landing"))),
            ingestion_api_url=environ.get("AUTH_INGESTION_API_URL", "http://127.0.0.1:8000"),
            database=environ.get("AUTH_DB_NAME", ALLOWED_DATABASE),
            connection_id=environ.get("AUTH_PIPELINE_CONN_ID", ALLOWED_CONNECTION_ID),
            db_host=environ.get("AUTH_DB_HOST", "127.0.0.1"),
            db_port=int(environ.get("AUTH_DB_PORT", "5432")),
            db_user=environ.get("AUTH_DB_USER", "postgres"),
            github_url=environ.get(
                "AUTH_GITHUB_URL", "https://github.com/RodrigoACM/card-authorization-pipeline"
            ),
            tableau_url=environ.get("AUTH_TABLEAU_URL") or None,
            tableau_workbooks={
                "daily": Path(environ.get(
                    "AUTH_TABLEAU_WORKBOOK",
                    str(repository / "tableau" / "card-authorizations-daily-themes.twb"),
                )),
                "health": Path(environ.get(
                    "AUTH_TABLEAU_HEALTH_WORKBOOK",
                    str(repository / "tableau" / "card-authorizations-health.twb"),
                )),
            },
            tableau_extract=Path(environ.get(
                "AUTH_TABLEAU_EXTRACT",
                str(repository / "tableau" / "data" / "card_authorizations.hyper"),
            )),
        )

    @property
    def seeds_dir(self) -> Path:
        return self.repository / "dbt" / "seeds"

    def ensure_development_target(self) -> None:
        """Refuse any action unless both the panel and Airflow point at development."""
        if self.database != ALLOWED_DATABASE:
            raise TargetNotAllowed(
                f"AUTH_DB_NAME is {self.database!r}; the panel only acts on {ALLOWED_DATABASE}."
            )
        if self.connection_id != ALLOWED_CONNECTION_ID:
            raise TargetNotAllowed(
                f"AUTH_PIPELINE_CONN_ID is {self.connection_id!r}; the panel only triggers "
                f"loads through {ALLOWED_CONNECTION_ID}."
            )
