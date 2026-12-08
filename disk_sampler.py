#!/usr/bin/env python3
"""磁盘占用高频采样器（核验辅助，由 verify.py 以子进程启动）。

用法:
    python3 -B disk_sampler.py <被监视目录> <结果JSON路径> <停止标记文件>

循环递归统计目录内所有文件与目录的已分配块字节（st_blocks*512，
与 ``du`` 口径一致），直到停止标记出现，然后把峰值与采样次数写入
结果 JSON。独立进程采样可避免与被核验线程争用 GIL。
"""

from __future__ import annotations

import json
import os
import sys
import time


def usage_bytes(path: str) -> int:
    total = 0
    stack = [path]
    while stack:
        directory = stack.pop()
        try:
            with os.scandir(directory) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            total += st.st_blocks * 512
            if entry.is_dir(follow_symlinks=False):
                stack.append(entry.path)
    return total


def main() -> int:
    if len(sys.argv) != 4:
        print("usage: disk_sampler.py <dir> <result.json> <stop-marker>", file=sys.stderr)
        return 2
    target, result_path, marker = sys.argv[1], sys.argv[2], sys.argv[3]
    target = os.path.abspath(target)

    peak = 0
    samples = 0
    deadline = time.monotonic() + 180  # 安全上限：父进程异常消失时不自旋永驻
    while not os.path.exists(marker) and time.monotonic() < deadline:
        used = usage_bytes(target)
        samples += 1
        if used > peak:
            peak = used
        if not os.path.isdir(target):
            time.sleep(0.05)
    with open(result_path, "w", encoding="utf-8") as fh:
        json.dump({"peak": peak, "samples": samples}, fh)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
