#!/usr/bin/env python3
"""Render the available one-minute samples in two lockbench runs. No dependencies."""
import argparse
import csv
import json
import math
from html import escape
from pathlib import Path

DOCS = Path(__file__).resolve().parents[2] / "docs" / "planning"
BASE = DOCS / "2026-12-17-xmysql-10m-hot-update-soak"
LATEST = DOCS / "2026-12-17-xmysql-10m-commit-pipeline"
INK, MUTED, GRID = "#132c43", "#50677a", "#dbe5ec"
OLD, NEW, LIMIT = "#8894be", "#006e68", "#bd481d"
LEFT, WIDTH, HEIGHT = 92, 944, 126


def load(stem):
    with stem.with_suffix(".csv").open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    report = json.loads(stem.with_suffix(".json").read_text(encoding="utf-8"))
    if [int(r["Minute"]) for r in rows] != list(range(1, len(rows)+1)):
        raise ValueError(f"{stem} needs consecutive minute samples")
    if (report["rows"], report["durationSeconds"], report["requestedClients"]) != (10000000, len(rows)*60, 512):
        raise ValueError(f"{stem} has a different workload size")
    if sum(int(r["Success"]) for r in rows) != report["observed"]["success"]:
        raise ValueError(f"{stem} successful operation totals differ")
    if any(int(r["HotSamples"]) == 0 or int(r["SampleCount"]) == 0 for r in rows):
        raise ValueError(f"{stem} has an empty sampling interval")
    return rows, report


def chart(before, after, zh):
    def tr(en, cn):
        return cn if zh else en

    name = tr("Single-row contention", "单行热点更新")
    out = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1080 916" width="1080" height="916" role="img">',
           f'<title>{name}</title>', '<rect width="1080" height="916" rx="14" fill="#fff"/>',
           '<g font-family="Arial, Microsoft YaHei, Noto Sans CJK SC, sans-serif">']

    def label(x, y, string, size=16, color=MUTED, weight=400, align="start"):
        out.append(f'<text x="{x}" y="{y}" font-size="{size}" fill="{color}" '
                   f'font-weight="{weight}" text-anchor="{align}">{escape(str(string))}</text>')

    def line(x1, y1, x2, y2, color=GRID, width=1, dash="none"):
        out.append(f'<path d="M{x1},{y1} L{x2},{y2}" stroke="{color}" '
                   f'stroke-width="{width}" stroke-dasharray="{dash}"/>')

    def x(m):
        return round(LEFT + (m - 1) * WIDTH / 84, 2)

    label(36, 45, name, 30, INK, 700)
    label(36, 77, tr("10M rows   /   512 clients   /   85 minutes   /   1-minute intervals",
                     "1,000 万行   /   512 并发   /   85 分钟   /   每分钟一个点"), 18)
    for pos, color, title in [(745, OLD, tr("Previous", "上轮")), (902, NEW, tr("Latest", "本轮"))]:
        line(pos, 46, pos + 35, 46, color, 4)
        label(pos + 45, 52, title, 18, INK, 600)
    line(36, 99, 1044, 99)
    if len(after[0]) != 85 or len(before[0]) < 85:
        raise ValueError("Expected 85 comparable minutes")
    panels = [
        ("HotP99ms", 1000, tr("Hot update P99 (s)", "热点更新 P99（秒）"), 10, 0,
         tr("Stopped early", "提前停止")),
        ("Errors", 1, tr("Errors per minute", "每分钟失败次数"), 100, 0,
         tr("Total", "累计") + f'  {after[1]["observed"]["failed"]:,}'),
        ("SuccessPerSec", 1, tr("Successful operations per second", "每秒成功操作数"), 250, 0,
         tr("Mean", "均值") + f'  {after[1]["observed"]["tps"]:,.2f}'),
        ("PeakRSSMiB", 1, tr("Server RSS, sampled peak (MiB)", "服务端 RSS 采样峰值（MiB）"), 100, 600,
         tr("Peak", "峰值") + f'  {after[1]["observed"]["peak"]:,.1f} MiB'),
    ]
    for i, (key, divisor, title, step, lo, summary) in enumerate(panels):
        values = [[float(r[key]) / divisor for r in run[0][:85]] for run in (before, after)]
        low = min(map(min, values))
        lo = min(lo, math.floor(low / step) * step)
        high = max(map(max, values))
        if not all(math.isfinite(v) for run in values for v in run):
            raise ValueError("Non-finite sample")
        if i == 0:
            high = max(40, high)
        while (high - lo) / step > 5:
            step *= 2
        hi = lo + step * max(1, math.ceil((high - lo) / step))
        top = 148 + i * 188
        label(36, top - 17, title, 20, INK, 600)
        label(1037, top - 17, summary, 18, NEW, 600, "end")

        def y(n):
            return round(top + HEIGHT * (hi - n) / (hi - lo), 2)

        for n in range(lo, hi + 1, step):
            line(LEFT, y(n), x(85), y(n))
            label(LEFT - 13, y(n) + 5, f"{n:,}", 15, MUTED, 400, "end")
        for m in [1, 15, 30, 45, 60, 75, 85]:
            line(x(m), top, x(m), top + HEIGHT)
            if i == 3:
                label(x(m), top + HEIGHT + 25, m, 16, MUTED, 400, "middle")
        for series, color, width in zip(values, (OLD, NEW), (2, 2.6)):
            points = " ".join(f"{x(j)},{y(v)}" for j, v in enumerate(series, 1))
            out.append(f'<polyline fill="none" stroke="{color}" stroke-width="{width}" '
                       f'stroke-linejoin="round" points="{points}"/>')
        if i == 0:
            line(LEFT, y(30), x(85), y(30), LIMIT, 1.7, "6 5")
            line(425, top - 23, 460, top - 23, LIMIT, 2, "6 5")
            label(470, top - 17, tr("30 s lock wait limit", "锁等待上限 30 秒"), 16, LIMIT)
    label(564, 899, tr("Elapsed minute", "运行分钟数"), 17, MUTED, 500, "middle")
    return "\n".join(out + ["</g></svg>", ""])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, default=BASE)
    parser.add_argument("--after", type=Path, default=LATEST)
    args = parser.parse_args()
    reference, target = load(args.before), load(args.after)
    for chinese, suffix in [(False, ".svg"), (True, ".zh-CN.svg")]:
        args.after.with_suffix(suffix).write_text(chart(reference, target, chinese), encoding="utf-8")
