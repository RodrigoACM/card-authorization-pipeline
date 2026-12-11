"""Apply the SQL migrations in sql/migrations to an explicitly named database.

    python migrate.py --database-url "postgresql://user@127.0.0.1:5432/autorizacoes_dev" \
        --expect-database autorizacoes_dev

The run stops before any DDL when the connection points at another database.
Each migration runs in its own transaction and is recorded once.
"""

from argparse import ArgumentParser
from pathlib import Path

MIGRATIONS_DIR = Path(__file__).resolve().parent / "sql" / "migrations"


def pending_migrations(applied: set[str], directory: Path = MIGRATIONS_DIR) -> list[Path]:
    return [path for path in sorted(directory.glob("*.sql")) if path.stem not in applied]


def apply_migrations(conn, expect_database: str, directory: Path = MIGRATIONS_DIR) -> list[str]:
    current = conn.execute("SELECT current_database()").fetchone()[0]
    if current != expect_database:
        raise SystemExit(f"Connected to {current!r}, expected {expect_database!r}. Nothing applied.")

    applied_now = []
    with conn.transaction():
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS public.schema_migrations (
                version text PRIMARY KEY,
                applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
    applied = {row[0] for row in conn.execute("SELECT version FROM public.schema_migrations")}
    for path in pending_migrations(applied, directory):
        with conn.transaction():
            conn.execute(path.read_text(encoding="utf-8"))
            conn.execute("INSERT INTO public.schema_migrations (version) VALUES (%s)", (path.stem,))
        applied_now.append(path.stem)
    return applied_now


def main():
    parser = ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--expect-database", required=True)
    args = parser.parse_args()

    import psycopg

    with psycopg.connect(args.database_url, autocommit=True) as conn:
        applied = apply_migrations(conn, args.expect_database)
    print("Applied: " + (", ".join(applied) if applied else "nothing, already up to date"))


if __name__ == "__main__":
    main()
