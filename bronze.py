"""Load a landed batch into Bronze and record every attempt in the audit."""

from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from pathlib import Path
import re
import subprocess

from contract import BATCH_ID_PATTERN, AuthorizationBatch


class BatchIntegrityError(ValueError):
    """The landed file does not match its notification or its manifest."""


@dataclass(frozen=True)
class LandedBatch:
    batch: AuthorizationBatch
    content_sha256: str

    @property
    def reference_date(self) -> date:
        return date.fromisoformat(self.batch.reference_date)


@dataclass(frozen=True)
class LoadResult:
    load_id: int
    batch_id: str
    row_count: int
    authorization_count: int
    requested_amount_cents: int


def read_landed_batch(
    landing_dir: Path, batch_id: str, expected_sha256: str | None = None
) -> LandedBatch:
    """Read and validate the original file against the v1 contract."""
    if not re.fullmatch(BATCH_ID_PATTERN, batch_id):
        raise BatchIntegrityError(f"Invalid batch ID: {batch_id!r}")
    path = landing_dir / f"{batch_id}.json"
    try:
        content = path.read_bytes()
    except FileNotFoundError:
        raise BatchIntegrityError(f"{path.name} is not in the landing directory.") from None

    digest = sha256(content).hexdigest()
    if expected_sha256 and digest != expected_sha256:
        raise BatchIntegrityError(
            f"{path.name} has SHA-256 {digest}, but the trigger announced {expected_sha256}."
        )
    try:
        batch = AuthorizationBatch.model_validate_json(content)
    except ValueError as error:
        raise BatchIntegrityError(f"{path.name} violates the batch contract: {error}") from None
    if batch.batch_id != batch_id:
        raise BatchIntegrityError(f"{path.name} declares batch ID {batch.batch_id}.")
    return LandedBatch(batch=batch, content_sha256=digest)


def code_revision(repository: Path) -> str | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(repository), "rev-parse", "HEAD"],
            capture_output=True, text=True, check=True, timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.strip() or None


INSERT_RECORD = """
    INSERT INTO bronze.authorization_records (
        batch_id, record_number, reference_date, format_version, hour, brand, card_variant,
        response_code, status, authorization_count, requested_amount_cents,
        max_requested_amount_cents, content_sha256, load_id
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def run_bronze_load(
    conn,
    landing_dir: Path,
    batch_id: str,
    *,
    dag_id: str,
    dag_run_id: str,
    expected_sha256: str | None = None,
    revision: str | None = None,
) -> LoadResult:
    """Replace the batch's Bronze rows in one transaction and audit the attempt.

    ``conn`` is a psycopg connection in autocommit mode, so that the audit row
    survives when the Bronze transaction rolls back.
    """
    if not conn.autocommit:
        raise ValueError("run_bronze_load needs an autocommit connection.")

    reference_date = None
    if re.fullmatch(BATCH_ID_PATTERN, batch_id):
        try:
            reference_date = date.fromisoformat(batch_id.removeprefix("authorizations-"))
        except ValueError:
            pass
    load_id = conn.execute(
        """
        INSERT INTO audit.batch_loads (
            batch_id, reference_date, status, dag_id, dag_run_id, code_revision, expected_sha256
        ) VALUES (%s, %s, 'running', %s, %s, %s, %s)
        RETURNING load_id
        """,
        (batch_id, reference_date, dag_id, dag_run_id, revision, expected_sha256),
    ).fetchone()[0]

    try:
        landed = read_landed_batch(landing_dir, batch_id, expected_sha256)
        batch = landed.batch
        with conn.transaction():
            # Serialize loads of the same batch; other batches proceed in parallel.
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (batch_id,))
            conn.execute(
                "DELETE FROM bronze.authorization_records WHERE batch_id = %s", (batch_id,)
            )
            with conn.cursor() as cursor:
                cursor.executemany(INSERT_RECORD, [
                    (
                        batch.batch_id, number, landed.reference_date, batch.format_version,
                        row.hour, row.brand, row.card_variant, row.response_code, row.status,
                        row.authorization_count, row.requested_amount_cents,
                        row.max_requested_amount_cents, landed.content_sha256, load_id,
                    )
                    for number, row in enumerate(batch.records, 1)
                ])
            rows, authorizations, amount = conn.execute(
                """
                SELECT count(*), coalesce(sum(authorization_count), 0),
                       coalesce(sum(requested_amount_cents), 0)
                FROM bronze.authorization_records
                WHERE batch_id = %s
                """,
                (batch_id,),
            ).fetchone()
            if (rows, authorizations) != (batch.row_count, batch.authorization_count):
                raise BatchIntegrityError(
                    f"Bronze holds {rows} rows and {authorizations} authorizations; the manifest "
                    f"declares {batch.row_count} and {batch.authorization_count}."
                )
            conn.execute(
                """
                UPDATE audit.batch_loads
                SET status = 'loaded', reference_date = %s, content_sha256 = %s,
                    declared_row_count = %s, declared_authorization_count = %s,
                    loaded_row_count = %s, loaded_authorization_count = %s,
                    loaded_requested_amount_cents = %s, finished_at = clock_timestamp()
                WHERE load_id = %s
                """,
                (
                    landed.reference_date, landed.content_sha256, batch.row_count,
                    batch.authorization_count, rows, authorizations, amount, load_id,
                ),
            )
    except Exception as error:
        conn.execute(
            """
            UPDATE audit.batch_loads
            SET status = 'failed', error_message = %s, finished_at = clock_timestamp()
            WHERE load_id = %s
            """,
            (f"{type(error).__name__}: {error}"[:4000], load_id),
        )
        raise

    return LoadResult(
        load_id=load_id,
        batch_id=batch_id,
        row_count=rows,
        authorization_count=authorizations,
        requested_amount_cents=amount,
    )
