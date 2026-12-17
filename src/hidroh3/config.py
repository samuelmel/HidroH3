"""Carregamento de configuração e fábrica de conexões DuckDB para o HidroH3."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = PROJECT_ROOT / "config" / "basins.yml"


def load_config(path: Path = CONFIG_PATH) -> dict[str, Any]:
    """Lê o arquivo YAML de parametrização das bacias e do motor DuckDB."""
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def ensure_lakehouse_dirs(root: Path = PROJECT_ROOT) -> dict[str, Path]:
    """Garante que os diretórios locais do lakehouse existam no disco."""
    dirs = {
        "raw": root / "data" / "raw",
        "bronze": root / "data" / "bronze",
        "silver": root / "data" / "silver",
        "gold": root / "data" / "gold",
        "warehouse": root / "data" / "warehouse",
        "tmp_duckdb": root / "data" / "tmp_duckdb",
    }
    for d in dirs.values():
        d.mkdir(parents=True, exist_ok=True)
    return dirs


def connect_duckdb(
    db_path: str | Path | None = None,
    *,
    load_extensions: bool = True,
    read_only: bool = False,
) -> duckdb.DuckDBPyConnection:
    """Abre conexão DuckDB configurada com limites de memória, spill e extensões espaciais/H3."""
    cfg = load_config()
    duck_cfg = cfg["duckdb"]
    dirs = ensure_lakehouse_dirs()

    if db_path is None:
        resolved_path = str(PROJECT_ROOT / duck_cfg["warehouse_path"])
    else:
        resolved_path = str(db_path)

    con = duckdb.connect(database=resolved_path, read_only=read_only)
    con.execute(f"SET memory_limit = '{duck_cfg['memory_limit']}';")
    con.execute(f"SET threads = {int(duck_cfg['threads'])};")
    con.execute(f"SET temp_directory = '{dirs['tmp_duckdb'].as_posix()}';")
    preserve_order = "true" if duck_cfg.get("preserve_insertion_order", False) else "false"
    con.execute(f"SET preserve_insertion_order = {preserve_order};")

    if load_extensions:
        con.execute("INSTALL spatial; LOAD spatial;")
        con.execute("INSTALL h3 FROM community; LOAD h3;")

    return con
