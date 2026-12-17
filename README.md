# HidroH3

Lakehouse geoespacial local-first de índice duplo (**Otto Pfafstetter ANA + Uber H3 Res 7/6**) para análise de disponibilidade, estresse hídrico e competição multissetorial no Brasil.

## Comandos rápidos (Fase 0)

```bash
uv sync --extra dev
uv run python -m hidroh3.verify_env
uv run pytest
cd dbt_hidroh3 && uv run dbt debug --profiles-dir .
```
