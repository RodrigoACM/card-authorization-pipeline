"""Immutable file storage for generated batches and the landing zone."""

import os
from pathlib import Path
from tempfile import NamedTemporaryFile


def write_once(path: Path, content: bytes) -> bool:
    """Publish a complete file once. Return False for an identical replay."""
    path.parent.mkdir(parents=True, exist_ok=True)
    output = NamedTemporaryFile(dir=path.parent, prefix=".batch-", delete=False)
    temp_path = Path(output.name)
    try:
        with output:
            output.write(content)
        # Windows rename rejects an existing destination; POSIX link does too.
        if os.name == "nt":
            temp_path.rename(path)
        else:
            os.link(temp_path, path)
    except FileExistsError:
        if path.read_bytes() != content:
            raise FileExistsError(f"{path.name} already contains a different batch.") from None
        return False
    finally:
        temp_path.unlink(missing_ok=True)
    return True
