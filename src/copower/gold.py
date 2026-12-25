"""Run dbt against the current silver snapshot."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from copower.analysis.enso import oni_path
from copower.lakehouse import snapshot_path
from copower.settings import settings

DBT_PROJECT = Path("dbt")


def build_gold(data_dir: Path | None = None, project: Path = DBT_PROJECT) -> None:
    """Build the marts and run their tests; raise if any of them fails.

    dbt runs in its own process. Inside this one it would keep `gold.duckdb` open for writing,
    and the analysis or the dashboard could not read it afterwards.
    """
    root = (data_dir or settings.data_dir).resolve()
    if not oni_path(root).exists():
        raise FileNotFoundError("the ONI series is missing; run `copower oni` first")
    location = str(project.resolve())
    # dbt's models read these paths, so the same DATA_DIR serves every step of the pipeline.
    environment = {
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        **os.environ,
        "SILVER_PARQUET": snapshot_path(root).as_posix(),
        "ONI_FILE": oni_path(root).as_posix(),
        "DBT_DUCKDB_PATH": (root / "gold.duckdb").as_posix(),
    }
    command = [sys.executable, "-m", "dbt.cli.main", "build"]
    result = subprocess.run(
        [*command, "--project-dir", location, "--profiles-dir", location],
        env=environment,
        check=False,
    )
    if result.returncode:
        raise RuntimeError("dbt build failed; the output above names the model or test")
