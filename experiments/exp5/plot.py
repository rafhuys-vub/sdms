"""Plot one E5 run:  uv run plot.py results/<run>   ->  results/<run>/timeline.png
(+ results/<run>/colocation.png when the run recorded colocation state)"""
import csv
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent
run = Path(sys.argv[1])
if not run.is_absolute():
    run = ROOT / "results" / run
rows = lambda name: list(csv.DictReader(open(run / name))) if (run / name).exists() else []

t_add = next(float(l.split("s]")[0][1:]) for l in open(run / "events.txt") if "ADD" in l)

fig, axes = plt.subplots(3, 1, figsize=(10, 9), sharex=True)

per_be = defaultdict(list)
for r in rows("replicas.csv"):
    per_be[r["backend"]].append((float(r["t"]), int(r["replicas"])))
for be, pts in sorted(per_be.items()):
    axes[0].step(*zip(*pts), where="post", label=be)
axes[0].set_ylabel("replicas of e5.events")
axes[0].legend()

sched = rows("sched.csv")
ts = [float(r["t"]) for r in sched]
axes[1].step(ts, [int(r["pending"]) for r in sched], where="post", label="pending")
axes[1].step(ts, [int(r["running"]) for r in sched], where="post", label="running")
axes[1].set_ylabel("scheduler tablets")
axes[1].legend()

per_q = defaultdict(list)
for r in rows("queries.csv"):
    per_q[r["query"]].append((float(r["t"]), int(r["latency_ms"]), r["ok"] == "1"))
for q, pts in sorted(per_q.items()):
    axes[2].plot([p[0] for p in pts], [p[1] for p in pts], ".", ms=3, label=q)
    bad = [p for p in pts if not p[2]]
    if bad:
        axes[2].plot([p[0] for p in bad], [p[1] for p in bad], "rx")
axes[2].set_ylabel("query latency (ms)")
axes[2].set_xlabel("t (s)")
if per_q:
    axes[2].legend()

for ax in axes:
    ax.axvline(t_add, color="k", ls="--", lw=1)
axes[0].set_title(f"{run.name}  (dashed: BE added)")
fig.tight_layout()
fig.savefig(run / "timeline.png", dpi=120)
print(run / "timeline.png")


# ---------------------------------------------------------------- colocation
if sched and "colocation_stable" in sched[0]:
    marks = {}
    for l in open(run / "events.txt"):
        t = float(l.split("s]")[0][1:])
        for key, label in (("ADD", "BE added"), ("alive", "BE alive"), ("first replica", "first replica"),
                           ("converged", "converged")):
            if key in l:
                marks[label] = t
    # unstable intervals of the colocation group (from the 5 s samples)
    unstable, start = [], None
    for r in sched:
        t, st = float(r["t"]), r["colocation_stable"] == "1"
        if not st and start is None:
            start = t
        if st and start is not None:
            unstable.append((start, t))
            start = None
    if start is not None:
        unstable.append((start, ts[-1]))

    fig, axes = plt.subplots(3, 1, figsize=(10, 9), sharex=True, gridspec_kw={"height_ratios": [3, 1, 2]})
    users = defaultdict(dict)
    for r in rows("replicas_users.csv"):
        users[r["backend"]][float(r["t"])] = int(r["replicas"])
    for i, (be, pts) in enumerate(sorted(per_be.items())):
        col = f"C{i}"
        off = 0.1 * i                                           # small offset: equal counts stay visible
        tot = [(t, n + users.get(be, {}).get(t, 0) + off) for t, n in pts]   # all tablets of the group
        axes[0].step(*zip(*tot), where="post", color=col, label=f"{be} (events + users)" if users else be)
        if users.get(be):                                       # the users share, dotted
            u = [(t, n + off) for t, n in sorted(users[be].items())]
            axes[0].step(*zip(*u), where="post", color=col, ls=":", lw=1)
    axes[0].set_ylabel("tablets per backend\n(BE i drawn +0.1·i)")
    axes[0].legend(fontsize=8, title="dotted: e5.users only" if users else None, title_fontsize=8)

    methods = sorted({r["join_method"] for r in sched})
    for j, m in enumerate(methods):
        pts = [float(r["t"]) for r in sched if r["join_method"] == m]
        axes[1].plot(pts, [j] * len(pts), "|", ms=12, mew=2, color="tab:green" if m == "COLOCATE" else "tab:red")
    axes[1].set_yticks(range(len(methods)), methods)
    axes[1].set_ylim(-0.7, len(methods) - 0.3)
    axes[1].set_ylabel("join plan")

    plan_at = lambda t: next((r["join_method"] for r in reversed(sched) if float(r["t"]) <= t), "?")
    q3 = per_q.get("q3", [])
    for m in methods:
        pts = [p for p in q3 if plan_at(p[0]) == m]
        if pts:
            axes[2].plot([p[0] for p in pts], [p[1] for p in pts], ".", ms=4,
                         color="tab:green" if m == "COLOCATE" else "tab:red", label=f"q3 join, plan {m}")
    bad = [p for p in q3 if not p[2]]
    if bad:
        axes[2].plot([p[0] for p in bad], [p[1] for p in bad], "kx", label="failed")
    axes[2].set_ylabel("q3 latency (ms)")
    axes[2].set_xlabel("t (s)")
    if q3:
        axes[2].legend(fontsize=8)

    for ax in axes:
        for a, b in unstable:
            ax.axvspan(a, b, color="0.85", zorder=0)
        for k, (label, t) in enumerate(marks.items()):
            ax.axvline(t, color="k", ls=["--", ":", "-.", "-"][k % 4], lw=1, label=None)
    axes[0].set_title(f"{run.name}  colocation (grey: group unstable; lines: "
                      + ", ".join(f"{l} {t:.0f}s" for l, t in marks.items()) + ")", fontsize=9)
    fig.tight_layout()
    fig.savefig(run / "colocation.png", dpi=120)
    print(run / "colocation.png")
