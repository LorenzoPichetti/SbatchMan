"""Import CRAB wrapper parsers and collect rows from CRAB run artifacts."""
import importlib.util
import json
import os
import re
import sqlite3
from pathlib import Path

import pandas as pd
import yaml
from sbatchman.visualize.utils.core import log


def _load_wrapper(path: Path):
    name = "crab_wrapper_" + re.sub(r"\W+", "_", str(path))
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load CRAB parser: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    read_data = getattr(module, "read_data", None)
    if not callable(read_data):
        raise AttributeError(f"CRAB parser {path} must define read_data(path)")
    return read_data


def parse_crab_directory(root: Path, output_path: Path, csv_files: bool = False) -> None:
    """Parse CRAB artifacts for every job-local config.json below ``root``."""
    root = Path(root).resolve()
    configs = sorted(root.rglob("config.json"))
    if not configs:
        raise FileNotFoundError(f"No CRAB config.json files found under {root}")
    wrappers_root = os.environ.get("CRAB_PATH_WRAPPERS")
    if not wrappers_root:
        log("CRAB_PATH_WRAPPERS is not set; CRAB wrapper parsers cannot be loaded.", "warn")

    tables = {}
    wrapper_cache = {}
    used_wrappers = set()
    for config_path in configs:
        job_root = config_path.parent
        log(f"CRAB data source: {config_path}")
        metadata_path = job_root / "metadata.yaml"
        if metadata_path.is_file():
            try:
                job_metadata = yaml.safe_load(metadata_path.read_text(encoding="utf-8")) or {}
            except (OSError, yaml.YAMLError) as exc:
                log(f"Could not read job metadata {metadata_path}: {exc}", "warn")
                job_metadata = {}
        else:
            log(f"Job metadata not found: {metadata_path}", "warn")
            job_metadata = {}
        job_variables = job_metadata.get("variables") or {}
        if not isinstance(job_variables, dict):
            log(f"Job variables in {metadata_path} are not a mapping; ignoring them.", "warn")
            job_variables = {}
        result_metadata = {
            "job_id": job_metadata.get("job_id"),
            "config_name": job_metadata.get("config_name"),
            "tag": job_metadata.get("tag"),
            **job_variables,
        }
        config = json.loads(config_path.read_text(encoding="utf-8"))
        experiments = config.get("experiments", {})
        for experiment_name, experiment in experiments.items():
            apps = experiment.get("apps", {})
            placed = sorted(
                ((app_id, app) for app_id, app in apps.items() if app.get("path")),
                key=lambda item: (0, int(item[0])) if item[0].isdigit() else (1, item[0]),
            )
            table_counts = {}
            for slot, (app_id, app) in enumerate(placed):
                wrapper_path = (Path(wrappers_root).expanduser() / app["path"]).resolve() if wrappers_root else None
                if wrapper_path is None or not wrapper_path.is_file():
                    log(f"CRAB parser missing for {config_path} app {app_id}: {wrapper_path or app['path']}", "warn")
                    continue
                if wrapper_path not in wrapper_cache:
                    try:
                        wrapper_cache[wrapper_path] = _load_wrapper(wrapper_path)
                    except Exception as exc:
                        log(f"CRAB parser unavailable {wrapper_path}: {exc}", "warn")
                        wrapper_cache[wrapper_path] = None
                read_data = wrapper_cache[wrapper_path]
                if read_data is None:
                    continue
                used_wrappers.add(wrapper_path)

                wrapper_name = re.sub(
                    r"\W+", "_", str(app["path"]).removesuffix(".py")
                ).strip("_").lower() or "crab_data"
                count = table_counts.get(wrapper_name, 0) + 1
                table_counts[wrapper_name] = count
                table = wrapper_name if count == 1 else f"{wrapper_name}_{count}"
                log(f"Using CRAB parser: {wrapper_path}")

                app_artifacts = job_root / experiment_name / "artifacts"
                for run_dir in sorted(app_artifacts.glob("run_*")):
                    app_dir = run_dir / f"app_{slot}"
                    if not app_dir.is_dir():
                        continue
                    for artifact in sorted(path for path in app_dir.rglob("*") if path.is_file()):
                        records = read_data(str(artifact))
                        if records is None:
                            continue
                        if not isinstance(records, list) or any(not isinstance(row, dict) for row in records):
                            raise TypeError(f"{wrapper_path}.read_data must return list[dict]")
                        for row in records:
                            tables.setdefault(table, []).append({
                                **row,
                                **job_variables,
                                **result_metadata,
                                "experiment": experiment_name,
                                "app_id": str(app_id),
                                "run": run_dir.name,
                                "wrapper": app["path"],
                            })

    log(f"CRAB parsers used: {', '.join(map(str, sorted(used_wrappers))) or 'none'}")

    output_path = Path(output_path)
    if csv_files:
        output_path.mkdir(parents=True, exist_ok=True)
        for old_csv in output_path.glob("*.csv"):
            old_csv.unlink()
        for name, rows in tables.items():
            pd.DataFrame(rows).to_csv(output_path / f"{name}.csv", index=False)
    else:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.unlink(missing_ok=True)
        Path(f"{output_path}-wal").unlink(missing_ok=True)
        Path(f"{output_path}-shm").unlink(missing_ok=True)
        with sqlite3.connect(output_path) as conn:
            for name, rows in tables.items():
                pd.DataFrame(rows).to_sql(name, conn, index=False, if_exists="replace")
