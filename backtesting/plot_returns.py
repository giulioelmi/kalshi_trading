"""Generate a lightweight cumulative-returns SVG from a CSV file.

Expected columns:
  - date (YYYY-MM-DD or parseable datetime)
  - pnl  (numeric, per-period PnL)
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd


def _scale(values, out_min: float, out_max: float):
    vmin, vmax = min(values), max(values)
    if vmax == vmin:
        mid = (out_min + out_max) / 2
        return [mid for _ in values]
    return [out_min + (v - vmin) * (out_max - out_min) / (vmax - vmin) for v in values]


def generate_returns_svg(input_csv: Path, output_svg: Path) -> None:
    df = pd.read_csv(input_csv)

    required = {"date", "pnl"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(sorted(missing))}")

    df = df.copy()
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["pnl"] = pd.to_numeric(df["pnl"], errors="coerce")
    df = df.dropna(subset=["date", "pnl"]).sort_values("date")

    if df.empty:
        raise ValueError("No valid rows after parsing date/pnl columns.")

    df["cum_pnl"] = df["pnl"].cumsum()

    width, height = 920, 420
    margin_left, margin_right = 70, 20
    margin_top, margin_bottom = 40, 60
    plot_w = width - margin_left - margin_right
    plot_h = height - margin_top - margin_bottom

    x_vals = list(range(len(df)))
    y_vals = df["cum_pnl"].tolist()

    x_scaled = _scale(x_vals, margin_left, margin_left + plot_w)
    y_scaled = _scale(y_vals, margin_top + plot_h, margin_top)

    points = " ".join(f"{x:.2f},{y:.2f}" for x, y in zip(x_scaled, y_scaled))

    start_date = df["date"].iloc[0].date().isoformat()
    end_date = df["date"].iloc[-1].date().isoformat()
    final_pnl = df["cum_pnl"].iloc[-1]

    y_min, y_max = min(y_vals), max(y_vals)

    svg = f"""<svg xmlns='http://www.w3.org/2000/svg' width='{width}' height='{height}' viewBox='0 0 {width} {height}'>
  <rect width='100%' height='100%' fill='white'/>
  <text x='{margin_left}' y='26' font-size='18' font-family='Arial' fill='#111'>Cumulative Returns</text>
  <text x='{margin_left}' y='{height - 12}' font-size='12' font-family='Arial' fill='#444'>Range: {start_date} → {end_date} | Final PnL: {final_pnl:.2f}</text>

  <line x1='{margin_left}' y1='{margin_top + plot_h}' x2='{margin_left + plot_w}' y2='{margin_top + plot_h}' stroke='#999' stroke-width='1'/>
  <line x1='{margin_left}' y1='{margin_top}' x2='{margin_left}' y2='{margin_top + plot_h}' stroke='#999' stroke-width='1'/>

  <text x='{margin_left - 60}' y='{margin_top + 4}' font-size='11' font-family='Arial' fill='#666'>max {y_max:.2f}</text>
  <text x='{margin_left - 60}' y='{margin_top + plot_h}' font-size='11' font-family='Arial' fill='#666'>min {y_min:.2f}</text>

  <polyline fill='none' stroke='#2563eb' stroke-width='3' points='{points}'/>

  <circle cx='{x_scaled[-1]:.2f}' cy='{y_scaled[-1]:.2f}' r='4' fill='#2563eb'/>
</svg>
"""

    output_svg.parent.mkdir(parents=True, exist_ok=True)
    output_svg.write_text(svg, encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create cumulative returns SVG from CSV.")
    parser.add_argument("--input", required=True, type=Path, help="Path to CSV with date,pnl columns")
    parser.add_argument("--output", required=True, type=Path, help="Output SVG path")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    generate_returns_svg(args.input, args.output)


if __name__ == "__main__":
    main()
