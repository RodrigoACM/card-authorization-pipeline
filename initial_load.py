"""Initial load of a history into Bronze, without one Airflow run per day.

    python initial_load.py --source ../Pipeline/landing --landing landing \
        --start 2026-01-01 --end 2026-12-31 \
        --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_prod" \
        --expect-database autorizacoes_prod            # dry run: counts only
    python initial_load.py ... --apply                 # lands and loads

This is how the 2026 history reached development (runbook steps Q5, Q6, and
G3): each file goes into the target landing directory unchanged and into
Bronze with the same audited load the DAG uses (``run_bronze_load``, DAG ID
``initial_load``). One ``dbt build`` then builds Silver and Gold for the whole
history at once, and ``backfill_quality.py`` records the quality decisions.
A full DAG run per day takes about 85 seconds; this takes a few seconds per
day. Days after the history go through the API and the DAG as usual.

Safe to run again: a day already in Bronze with the same content is skipped.
A different file for a day that already landed stops the load, as the API
would refuse it (HTTP 409).
"""

from argparse import ArgumentParser
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path

from landing import write_once
from replay_batches import batch_files

DAG_ID = "initial_load"
ALLOWED_DATABASES = ("autorizacoes_dev", "autorizacoes_prod", "authorizations_ci")


def loaded_hashes(conn) -> dict[str, str]:
    """Content hash of the rows each batch has in Bronze now."""
    return dict(conn.execute(
        "SELECT DISTINCT batch_id, content_sha256 FROM bronze.authorization_records"
    ).fetchall())


def plan(files: list[Path], loaded: dict[str, str]) -> tuple[list[tuple[Path, str]], list[Path]]:
    """Split the files into (file, hash) to load and files already in Bronze."""
    to_load, skipped = [], []
    for path in files:
        digest = sha256(path.read_bytes()).hexdigest()
        if loaded.get(path.stem) == digest:
            skipped.append(path)
        else:
            to_load.append((path, digest))
    return to_load, skipped


def load(conn, to_load, landing_dir: Path, *, revision: str | None, log=print) -> int:
    from bronze import run_bronze_load

    run_id = f"{DAG_ID}__{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    for number, (path, digest) in enumerate(to_load, 1):
        write_once(landing_dir / path.name, path.read_bytes())
        result = run_bronze_load(
            conn, landing_dir, path.stem, dag_id=DAG_ID, dag_run_id=run_id,
            expected_sha256=digest, revision=revision,
        )
        log(f"[{number}/{len(to_load)}] {path.stem}: {result.row_count} rows, "
            f"{result.authorization_count} authorizations")
    return len(to_load)


def main(argv=None) -> None:
    parser = ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--landing", type=Path, required=True,
                        help="the target environment's landing directory")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--expect-database", required=True, choices=ALLOWED_DATABASES)
    parser.add_argument("--apply", action="store_true",
                        help="Land and load. Without it, only count.")
    args = parser.parse_args(argv)

    import psycopg

    from bronze import code_revision

    files = batch_files(args.source, args.start, args.end)
    if args.source.resolve() == args.landing.resolve():
        raise SystemExit("--source and --landing are the same directory. Nothing was loaded.")
    with psycopg.connect(args.database_url, autocommit=True) as conn:
        current = conn.execute("SELECT current_database()").fetchone()[0]
        if current != args.expect_database:
            raise SystemExit(f"Connected to {current!r}, expected {args.expect_database!r}. "
                             "Nothing was loaded.")
        to_load, skipped = plan(files, loaded_hashes(conn))
        print(f"{len(files)} days from {args.start} to {args.end}: {len(to_load)} to load, "
              f"{len(skipped)} already in Bronze with the same content.", flush=True)
        if not args.apply:
            print("Dry run. Add --apply to land and load them.")
            return
        loaded = load(conn, to_load, args.landing,
                      revision=code_revision(Path(__file__).resolve().parent),
                      log=lambda line: print(line, flush=True))
    print(f"Loaded {loaded} days into Bronze of {args.expect_database}.")


if __name__ == "__main__":
    main()
