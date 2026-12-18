"""CLI multiplataforma do HidroH3 (substitui `make` no Windows PowerShell)."""

from __future__ import annotations

import subprocess
import sys

from hidroh3.config import PROJECT_ROOT

COMMANDS: dict[str, list[list[str]]] = {
    "verify-env": [[sys.executable, "-m", "hidroh3.verify_env"]],
    "ingest-ana": [[sys.executable, "-m", "hidroh3.ingest.ana_hydro"]],
    "ingest-inmet": [[sys.executable, "-m", "hidroh3.ingest.inmet_parser"]],
    "build-silver": [[sys.executable, "-m", "hidroh3.spatial.h3_bridges"]],
    "build-demand": [[sys.executable, "-m", "hidroh3.spatial.hydro_demand"]],
    "export-geo": [[sys.executable, "-m", "hidroh3.spatial.export_gold"]],
    "build-dashboard": [[sys.executable, "-m", "hidroh3.app.build_dashboard"]],
    "graficos": [[sys.executable, "scripts/gerar_graficos.py"]],
    "list-regions": [[sys.executable, "-m", "hidroh3.spatial.national_batch", "--list"]],
    "dagster-dev": [
        [sys.executable, "-m", "dagster", "dev", "-m", "orchestration.dagster_app.definitions"]
    ],
    "test": [[sys.executable, "-m", "pytest"]],
}


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in {"-h", "--help"} or args[0] not in COMMANDS:
        print("Uso: uv run hidroh3 <comando>")
        print("Comandos disponíveis:", ", ".join(sorted(COMMANDS)))
        return 0 if args and args[0] in {"-h", "--help"} else 1

    for cmd in COMMANDS[args[0]]:
        full_cmd = [*cmd, *args[1:]]
        rc = subprocess.call(full_cmd, cwd=PROJECT_ROOT)
        if rc != 0:
            return rc
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
