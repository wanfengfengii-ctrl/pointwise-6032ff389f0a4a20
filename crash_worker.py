"""强停/恢复核验用的子进程工人。

用法:
    python3 -B crash_worker.py <数据目录> <模式>

模式:
    durable            正常提交 2 批并确认第 1 批后退出 0
    fault-midwrite     提交第 1 批后，在第 2 批写盘中途硬退出 (137)
    fault-prerename    第 2 批写完 fsync 后、原子改名前硬退出
    fault-postrename   第 2 批改名并 fsync 目录后、更新索引前硬退出
    killloop           不断提交 64 KiB 批次，直到被父进程 SIGKILL
"""

from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import recordings  # noqa: E402
from wavetools import PROBE_NAME as PROBE  # noqa: E402
from wavetools import pattern_wave  # noqa: E402

BIG = 16 * 1024 * 1024


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: crash_worker.py <dir> <mode>", file=sys.stderr)
        return 2
    directory, mode = sys.argv[1], sys.argv[2]
    store = recordings.open(directory)

    if mode == "durable":
        b1 = pattern_wave(10, 1024)
        n1 = store.commit({PROBE: b1})
        assert n1 == 1, n1
        assert store.ack(1) == 1
        b2 = pattern_wave(20, 2048)
        n2 = store.commit({PROBE: b2})
        assert n2 == 2, n2
        print("WORKER_DURABLE_OK", flush=True)
        store.close()
        return 0

    if mode.startswith("fault-"):
        point = mode[len("fault-") :]
        b1 = pattern_wave(10, 1024)
        assert store.commit({PROBE: b1}) == 1
        os.environ["PW_FAULT_POINT"] = point
        big = pattern_wave(99, BIG)
        store.commit({PROBE: big})  # 故障注入点会 os._exit(137)
        print("FAULT_NOT_TRIGGERED", flush=True)
        return 1

    if mode == "killloop":
        i = 0
        while True:
            store.commit({PROBE: pattern_wave(1000 + i, 64 * 1024)})
            i += 1

    print(f"unknown mode: {mode}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
