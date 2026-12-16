"""Read-only views of the development audit tables: latest batches and deployments."""

from decimal import Decimal

from .config import ALLOWED_DATABASE, Settings, TargetNotAllowed

OPTIONAL_TABLES = (
    "audit.batch_quality_results", "audit.batch_reviews", "audit.batch_publications",
    "audit.batch_reconciliation",
)


def build_query(available: set[str]) -> str:
    """Join only the audit tables the applied migrations have created."""
    columns = ["l.batch_id", "l.reference_date", "l.status AS load_status", "l.finished_at",
               "l.loaded_authorization_count"]
    joins = []
    if "audit.batch_quality_results" in available:
        columns += ["q.outcome AS quality_outcome", "q.rejection_reasons", "q.decline_rate"]
        joins.append("""LEFT JOIN LATERAL (
            SELECT outcome, rejection_reasons, decline_rate FROM audit.batch_quality_results
            WHERE load_id = l.load_id ORDER BY result_id DESC LIMIT 1) q ON true""")
    if "audit.batch_reviews" in available:
        columns.append("r.decision AS review_decision")
        joins.append("""LEFT JOIN LATERAL (
            SELECT decision FROM audit.batch_reviews
            WHERE load_id = l.load_id ORDER BY review_id DESC LIMIT 1) r ON true""")
    if "audit.batch_publications" in available:
        columns += ["p.decline_rule_version", "p.is_decline_alert", "p.alert_status"]
        joins.append("""LEFT JOIN LATERAL (
            SELECT decline_rule_version, is_decline_alert, alert_status
            FROM audit.batch_publications
            WHERE load_id = l.load_id ORDER BY publication_id DESC LIMIT 1) p ON true""")
    if "audit.batch_reconciliation" in available:
        # The latest check of each layer of the load: true when every one matched.
        columns += ["c.reconciled", "c.reconciliation_problems"]
        joins.append("""LEFT JOIN LATERAL (
            SELECT bool_and(matches) AS reconciled,
                   array_remove(array_agg(CASE WHEN NOT matches
                       THEN stage || ': ' || difference END), NULL) AS reconciliation_problems
            FROM (SELECT DISTINCT ON (stage) stage, matches, difference
                  FROM audit.batch_reconciliation
                  WHERE load_id = l.load_id AND batch_id = l.batch_id
                  ORDER BY stage, reconciliation_id DESC) latest) c ON true""")
    return (
        f"SELECT {', '.join(columns)} FROM ("
        "SELECT DISTINCT ON (batch_id) * FROM audit.batch_loads "
        "ORDER BY batch_id, started_at DESC) l "
        + " ".join(joins)
        + " ORDER BY l.started_at DESC LIMIT %s"
    )


def connect(settings: Settings):
    import psycopg

    # The session is read-only: this view can never write, whatever the query.
    return psycopg.connect(
        host=settings.db_host, port=settings.db_port, dbname=settings.database,
        user=settings.db_user, connect_timeout=5,
        options="-c default_transaction_read_only=on",
    )


def recent_batches(settings: Settings, limit: int = 30, connector=connect,
                   expected_database: str = ALLOWED_DATABASE) -> list[dict]:
    if settings.database != expected_database:
        raise TargetNotAllowed(f"The panel only reads {expected_database}.")
    with connector(settings) as conn:
        current = conn.execute("SELECT current_database()").fetchone()[0]
        if current != expected_database:
            raise TargetNotAllowed(f"Connected to {current!r}, expected {expected_database!r}.")
        if conn.execute("SELECT to_regclass('audit.batch_loads')").fetchone()[0] is None:
            return []
        available = {
            name for name in OPTIONAL_TABLES
            if conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()[0] is not None
        }
        cursor = conn.execute(build_query(available), (limit,))
        names = [column.name for column in cursor.description]
        return [
            {name: _plain(value) for name, value in zip(names, row, strict=True)}
            for row in cursor.fetchall()
        ]


def _plain(value):
    if isinstance(value, Decimal):
        return float(value)
    if value is None or isinstance(value, (bool, int, str, list)):
        return value
    return str(value)


def recent_deployments(settings: Settings, limit: int = 8, connector=connect,
                       expected_database: str = ALLOWED_DATABASE) -> list[dict]:
    """The latest deployments of development (audit.deployments), newest first."""
    if settings.database != expected_database:
        raise TargetNotAllowed(f"The panel only reads {expected_database}.")
    with connector(settings) as conn:
        current = conn.execute("SELECT current_database()").fetchone()[0]
        if current != expected_database:
            raise TargetNotAllowed(f"Connected to {current!r}, expected {expected_database!r}.")
        if conn.execute("SELECT to_regclass('audit.deployments')").fetchone()[0] is None:
            return []
        has_kind = conn.execute(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = 'audit' "
            "AND table_name = 'deployments' AND column_name = 'kind'").fetchone() is not None
        cursor = conn.execute(
            "SELECT environment, commit_sha, previous_sha, status, migrations_applied, "
            "workflow_run_url, message, recorded_at, "
            + ("kind" if has_kind else "'deploy' AS kind")
            + " FROM audit.deployments ORDER BY deployment_id DESC LIMIT %s",
            (limit,),
        )
        names = [column.name for column in cursor.description]
        return [
            {name: _plain(value) for name, value in zip(names, row, strict=True)}
            for row in cursor.fetchall()
        ]
