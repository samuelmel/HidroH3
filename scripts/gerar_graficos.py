"""Gera os gráficos de resultados do HidroH3 em `img/` a partir de `docs/resultados/`.

Uso:
    uv run python scripts/gerar_graficos.py
"""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
METRICS_PATH = ROOT / "docs" / "resultados" / "metricas_piloto_sao_francisco.json"
IMG_DIR = ROOT / "img"

# Paleta fixa do projeto
AZUL = "#2a78d6"
LARANJA = "#eb6834"
VERDE = "#1baf7a"
ROXO = "#6250d6"
CINZA = "#898781"
VERMELHO = "#d03b3b"


def _fmt_br(val: float, decimals: int = 1) -> str:
    return f"{val:,.{decimals}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _style_ax(ax: plt.Axes) -> None:
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#cbd5e1")
    ax.spines["bottom"].set_color("#cbd5e1")
    ax.grid(axis="x", linestyle="--", alpha=0.35, color="#94a3b8")
    ax.set_axisbelow(True)


def plot_demanda_setores(metrics: dict) -> Path:
    setores = metrics["setores_m3s"]
    items = sorted(setores.items(), key=lambda kv: kv[1])
    labels = [k for k, _ in items]
    values = [v for _, v in items]
    total = sum(values)

    colors = [LARANJA if k == "Irrigação" else AZUL if k == "Abastecimento" else CINZA for k in labels]

    fig, ax = plt.subplots(figsize=(9.5, 4.8), dpi=150)
    bars = ax.barh(labels, values, color=colors, height=0.62)
    _style_ax(ax)

    for bar, val in zip(bars, values, strict=True):
        pct = 100.0 * val / total if total else 0.0
        ax.text(
            val + max(values) * 0.015,
            bar.get_y() + bar.get_height() / 2,
            f"{_fmt_br(val, 1)} m³/s ({_fmt_br(pct, 1)}%)",
            va="center",
            ha="left",
            fontsize=9.5,
            color="#1e293b",
            fontweight="bold" if val == max(values) else "normal",
        )

    ax.set_xlim(0, max(values) * 1.32)
    ax.set_xlabel("Vazão contínua equivalente outorgada (m³/s)", fontsize=10, color="#334155")
    ax.set_title(
        "Irrigação concentra 81,0% da demanda consuntiva outorgada no São Francisco",
        fontsize=12.5,
        fontweight="bold",
        color="#0f172a",
        pad=14,
        loc="left",
    )
    fig.tight_layout()
    out = IMG_DIR / "01_demanda_setores.png"
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return out


def plot_serie_mensal_iech_clima(metrics: dict) -> Path:
    ts = metrics["timeseries"]
    meses = [d["ano_mes"] for d in ts]
    iech = [d["iech"] for d in ts]
    z3m = [d["z3m"] for d in ts]
    x = np.arange(len(meses))

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(10.5, 6.0), dpi=150, sharex=True)

    # Painel 1: IECH médio mensal
    ax1.plot(x, iech, color=LARANJA, marker="o", linewidth=2.2, markersize=4.5, label="IECH médio (0–100)")
    ax1.axhline(
        np.mean(iech),
        color=CINZA,
        linestyle="--",
        linewidth=1.2,
        label=f"Média 24 meses ({_fmt_br(float(np.mean(iech)), 1)})",
    )
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.grid(axis="y", linestyle="--", alpha=0.35, color="#94a3b8")
    ax1.set_ylabel("IECH médio (0–100)", fontsize=10, color="#334155")
    ax1.set_ylim(min(iech) - 3.0, max(iech) + 3.5)
    ax1.legend(loc="upper right", frameon=False, fontsize=9)
    ax1.set_title(
        "Estresse composto (IECH) acompanha os ciclos de déficit pluviométrico trimestral (Z-3m)",
        fontsize=12,
        fontweight="bold",
        color="#0f172a",
        pad=12,
        loc="left",
    )

    # Painel 2: Anomalia pluviométrica Z-3m
    bar_colors = [VERMELHO if v <= -0.5 else LARANJA if v < 0 else AZUL for v in z3m]
    ax2.bar(x, z3m, color=bar_colors, width=0.68, alpha=0.88)
    ax2.axhline(0.0, color="#334155", linewidth=0.9)
    ax2.axhline(-1.0, color=VERMELHO, linestyle="--", linewidth=1.2)
    ax2.text(
        len(meses) - 0.5,
        -1.06,
        "Limiar seca moderada (Z = -1,0)",
        color=VERMELHO,
        fontsize=8.8,
        fontweight="bold",
        ha="right",
        va="top",
    )
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.grid(axis="y", linestyle="--", alpha=0.35, color="#94a3b8")
    ax2.set_ylabel("Anomalia Z-3m (SPI-3 proxy)", fontsize=10, color="#334155")
    ax2.set_ylim(-1.28, 0.96)
    ax2.set_xticks(x[::2])
    ax2.set_xticklabels(meses[::2], rotation=35, ha="right", fontsize=8.5)

    fig.tight_layout()
    out = IMG_DIR / "02_serie_mensal_iech_clima.png"
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return out


def plot_hotspots_sao_francisco(metrics: dict) -> Path:
    hs = metrics["hotspots"]
    nomes = [
        "Oeste Baiano\n(Aquífero Urucuia)",
        "Norte de Minas\n(Verde Grande)",
        "Submédio São Francisco\n(Petrolina/Juazeiro)",
    ]
    n_sup = [h["n_sup"] for h in hs]
    n_sub = [h["n_sub"] for h in hs]
    iech_pico = [h["iech_pico"] for h in hs]
    iech_med = [h["iech_medio"] for h in hs]

    x = np.arange(len(nomes))
    w = 0.34

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.8), dpi=150)

    # Esquerda: Superficiais vs Subterrâneas (migração para aquíferos)
    b1 = ax1.bar(x - w / 2, n_sup, width=w, color=AZUL, label="Outorgas superficiais")
    b2 = ax1.bar(x + w / 2, n_sub, width=w, color=ROXO, label="Poços subterrâneos")
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.grid(axis="y", linestyle="--", alpha=0.35, color="#94a3b8")
    ax1.set_xticks(x)
    ax1.set_xticklabels(nomes, fontsize=9)
    ax1.set_ylabel("Número de outorgas ativas", fontsize=9.5, color="#334155")
    ax1.set_ylim(0, max(max(n_sup), max(n_sub)) * 1.2)
    ax1.legend(loc="upper left", frameon=False, fontsize=8.8)
    ax1.set_title("Pressão superficial vs. subterrânea", fontsize=10.5, fontweight="bold", loc="left")

    for bars in (b1, b2):
        for bar in bars:
            v = bar.get_height()
            ax1.text(
                bar.get_x() + bar.get_width() / 2,
                v + 65,
                f"{int(v):,}".replace(",", "."),
                ha="center",
                va="bottom",
                fontsize=8.5,
                color="#1e293b",
            )

    # Direita: IECH Médio vs Pico
    b3 = ax2.bar(x - w / 2, iech_med, width=w, color=VERDE, label="IECH médio (12 meses)")
    b4 = ax2.bar(x + w / 2, iech_pico, width=w, color=VERMELHO, label="IECH pico na célula crítica")
    ax2.axhline(50.0, color=VERMELHO, linestyle="--", linewidth=1.0, alpha=0.7, label="Alerta alto estresse (50)")
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.grid(axis="y", linestyle="--", alpha=0.35, color="#94a3b8")
    ax2.set_xticks(x)
    ax2.set_xticklabels(nomes, fontsize=9)
    ax2.set_ylabel("Índice IECH (0–100)", fontsize=9.5, color="#334155")
    ax2.set_ylim(0, 95)
    ax2.legend(loc="upper left", frameon=False, fontsize=8.5)
    ax2.set_title("Intensidade do estresse composto", fontsize=10.5, fontweight="bold", loc="left")

    for bars in (b3, b4):
        for bar in bars:
            v = bar.get_height()
            ax2.text(
                bar.get_x() + bar.get_width() / 2,
                v + 1.5,
                _fmt_br(v, 1),
                ha="center",
                va="bottom",
                fontsize=8.5,
                color="#1e293b",
            )

    fig.suptitle(
        "Oeste Baiano e Norte de Minas concentram pressão em poços; Submédio lidera em outorgas superficiais",
        fontsize=11.5,
        fontweight="bold",
        color="#0f172a",
        y=1.02,
    )
    fig.tight_layout()
    out = IMG_DIR / "03_hotspots_sao_francisco.png"
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return out


def main() -> None:
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    for fn in (plot_demanda_setores, plot_serie_mensal_iech_clima, plot_hotspots_sao_francisco):
        p = fn(metrics)
        print(f"Gerado: {p.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
