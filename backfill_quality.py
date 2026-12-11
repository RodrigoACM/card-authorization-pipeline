"""Record quality decisions for Bronze loads that predate the quality stage.

Batches loaded before the Silver stage existed have no row in
audit.batch_quality_results, so the D-1 arrival check would call them
not_loaded. After a successful ``dbt build``, this script records the decision
that silver.batch_quality already holds for each such load, with the DAG ID
``quality_backfill``. It never changes Bronze or Silver, and a load that
already has a decision is skipped, so running it twice adds nothing.

A low-volume batch gets ``pending_review`` here too, but no Airflow run is
waiting for its answer. To review it, trigger ``authorization_batch_bronze``
for that batch in the Airflow UI: the reload asks for the decision.

    python backfill_quality.py --database-url "postgresql://<user>@127.0.0.1:5432/autorizacoes_dev" \\
        --expect-database autorizacoes_dev            # dry run: lists what it would record
    python backfill_quality.py ... --apply            # records the decisions
"""

from argparse import ArgumentParser
from datetime import datetime, timezone

from quality import record_quality_result

DAG_ID = "quality_backfill"


def pending_loads(conn) -> list[tuple[str, int]]:
    """Batches in Silver whose current load has no quality decision yet."""
    return conn.execute(
        """
        SELECT quality.batch_id, quality.load_id
        FROM silver.batch_quality AS quality
        WHERE NOT EXISTS (
            SELECT 1 FROM audit.batch_quality_results AS results
            WHERE results.load_id = quality.load_id
        )
        ORDER BY quality.reference_date
        """
    ).fetchall()


def backfill(conn, expect_database: str, *, apply: bool, revision: str | None = None) -> dict[str, int]:
    current = conn.execute("SELECT current_database()").fetchone()[0]
    if current != expect_database:
        raise SystemExit(f"Connected to {current!r}, expected {expect_database!r}. Nothing recorded.")

    pending = pending_loads(conn)
    counts = {"pending": len(pending), "accepted": 0, "rejected": 0, "pending_review": 0}
    if not apply:
        return counts
    run_id = f"backfill__{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    with conn.transaction():
        for batch_id, load_id in pending:
            outcome = record_quality_result(
                conn, batch_id, load_id, dag_id=DAG_ID, dag_run_id=run_id, revision=revision,
            )
            counts[outcome.outcome] += 1
    return counts


def main():
    parser = ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--expect-database", required=True)
    parser.add_argument("--apply", action="store_true", help="Record the decisions. Without it, only count them.")
    args = parser.parse_args()

    from pathlib import Path

    import psycopg

    from bronze import code_revision

    with psycopg.connect(args.database_url, autocommit=True) as conn:
        counts = backfill(
            conn, args.expect_database, apply=args.apply,
            revision=code_revision(Path(__file__).resolve().parent),
        )
    if args.apply:
        print(
            f"Recorded {counts['accepted']} accepted, {counts['rejected']} rejected, and "
            f"{counts['pending_review']} pending review decisions."
        )
        if counts["pending_review"]:
            print(
                "Low-volume batches wait for review: trigger authorization_batch_bronze for "
                "each of them in the Airflow UI to approve or reject it."
            )
    else:
        print(f"Dry run: {counts['pending']} loads have no quality decision. Add --apply to record them.")


if __name__ == "__main__":
    main()
