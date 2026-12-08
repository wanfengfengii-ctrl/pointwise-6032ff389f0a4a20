#!/usr/bin/env python3
"""山口泵站录波库 —— 真实业务演示（`.pointwise-runtime.json` 的 demo）。

模拟泵站两台探头采录 5 批波形，复核台通过 pending() 重连后逐批补算
峰峰值，随后 ack + compact 回收。规模为便于阅读的小波形；
原题要求的 8 轮 × 每批 3 MiB、磁盘峰值 ≤ 20 MiB、强停恢复与并发
核验由 ``python3 -B verify.py`` 实际执行。
"""

from __future__ import annotations

import math
import os
import shutil
import struct
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import recordings  # noqa: E402
from recordings import peak_to_peak  # noqa: E402

PROBES = ["1号泵-振动探头", "2号泵-压力探头"]
SAMPLES_PER_BATCH = 8192  # 每批每探头 16 KiB 小端 int16


def pump_wave(seed: int, samples: int, kind: int) -> bytes:
    """构造带基频、谐波与少量确定性扰动的泵机组录波（int16 小端）。"""
    rng_state = seed * 7919 + kind * 104729 + 17
    values = []
    for i in range(samples):
        t = i / samples
        rng_state = (rng_state * 1103515245 + 12345) & 0xFFFFFFFF
        noise = ((rng_state & 0xFFFF) / 65535.0 - 0.5) * 180.0
        if kind == 0:  # 振动：基频 25 Hz + 二倍频
            v = 9000 * math.sin(2 * math.pi * 25 * t + seed) \
                + 2600 * math.sin(2 * math.pi * 50 * t + 0.7) + noise
        else:  # 压力：慢变周期 + 高频脉动
            v = 12000 * math.sin(2 * math.pi * 4 * t + seed * 0.3) \
                + 1500 * math.sin(2 * math.pi * 120 * t) + noise * 0.4
        # 第 5 批注入一次明显冲击，便于复核峰峰值体现异常。
        if seed % 5 == 0 and samples // 2 <= i < samples // 2 + 64:
            v += 22000
        values.append(max(-32768, min(32767, int(round(v)))))
    return struct.pack("<%dh" % samples, *values)


def dir_size(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.stat(os.path.join(root, name)).st_blocks * 512
            except OSError:
                pass
    return total


def main() -> int:
    demo_root = os.path.join(ROOT, ".pointwise-run")
    os.makedirs(demo_root, exist_ok=True)
    data_dir = tempfile.mkdtemp(prefix="demo-yamaguchi-", dir=demo_root)
    print("=" * 72)
    print("山口泵站录波库 · 业务演示")
    print(f"数据目录: {data_dir}")
    print(f"探头: {PROBES}；每轮 {5} 批，每批每探头 {SAMPLES_PER_BATCH} 个 int16 样本")
    print("=" * 72)

    store = recordings.open(data_dir)
    print("\n[采录] 逐批 commit（单进程多线程库，批号从 1 连续）")
    waves: dict[int, dict[str, bytes]] = {}
    for batch_no in range(1, 6):
        batch = {}
        for kind, probe in enumerate(PROBES):
            seed = batch_no * 10 + kind + 1
            batch[probe] = pump_wave(seed, SAMPLES_PER_BATCH, kind)
        n = store.commit(batch)
        waves[n] = batch
        sizes = ", ".join(f"{p}={len(batch[p])}B" for p in PROBES)
        print(f"  commit -> 批号 {n:>2}（{sizes}）")
        time.sleep(0.02)

    print("\n[复核台] 重连后 pending() 逐批补算峰峰值（小端 int16: max-min）")
    # 模拟复核台“重连”：关闭采录句柄后重新 open，水位与待补传批次仍在。
    store.close()
    reviewer = recordings.open(data_dir)
    wm, pending = reviewer.pending()
    print(f"  重连成功：确认水位={wm}，待补传 {len(pending)} 批")
    print(f"  {'批号':>4} | {'探头':<18} | {'样本数':>7} | {'峰峰值':>8}")
    print("  " + "-" * 56)
    for n, batch in pending:
        for probe in PROBES:
            data = batch[probe]
            p2p = peak_to_peak(data)
            print(f"  {n:>4} | {probe:<18} | {len(data) // 2:>7} | {p2p:>8d}")

    print("\n[现行值] current() 每个探头的最新批号与峰峰值")
    for probe, (n, data) in reviewer.current().items():
        print(f"  {probe:<18} 最新批={n}  峰峰值={peak_to_peak(data)}")

    print("\n[确认与回收] ack(5) 后 compact()")
    print(f"  ack(5) -> 水位 {reviewer.ack(5)}；旧确认 ack(2) -> {reviewer.ack(2)}（不回退）")
    freed = reviewer.compact()
    wm2, rest = reviewer.pending()
    print(f"  compact 释放约 {freed / 1024:.1f} KiB；回收后 pending 水位={wm2}，剩余 {len(rest)} 批")
    print("  回收后 current 仍可读取：")
    for probe, (n, data) in reviewer.current().items():
        print(f"    {probe:<18} 批号={n} 峰峰值={peak_to_peak(data)}")
    reviewer.close()

    size = dir_size(data_dir)
    print(f"\n演示目录最终落盘占用: {size / 1024:.1f} KiB（仅保留各探头现行末批）")
    shutil.rmtree(data_dir, ignore_errors=True)

    print("\n演示完成。完整验收（8 轮 × 5 批 × 3 MiB、峰值 ≤ 20 MiB、")
    print("强停半写恢复、多线程并发与压实响应）请运行: python3 -B verify.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
