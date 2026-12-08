"""核验/演示共用的确定性录波生成与峰峰值工具（仅测试与演示使用）。"""

from __future__ import annotations

import struct

BLOCK_SAMPLES = 32
BLOCK_BYTES = BLOCK_SAMPLES * 2  # 小端 int16

# 核验场景统一使用的探头名（崩溃子进程与父进程必须一致）。
PROBE_NAME = "pump-1"


def _block_values(seed: int) -> list[int]:
    """由种子生成 32 个互不相同的确定性 int16 样本。"""
    x = (seed * 2654435761) & 0xFFFFFFFF
    values: list[int] = []
    for _ in range(BLOCK_SAMPLES):
        x = (x * 1103515245 + 12345) & 0xFFFFFFFF
        v = x & 0xFFFF
        if v >= 0x8000:
            v -= 0x10000  # 转成有符号 int16
        values.append(v)
    return values


def pattern_wave(seed: int, nbytes: int) -> bytes:
    """生成 ``nbytes`` 字节的小端 int16 录波（32 样本块重复）。

    长度要求为偶数且为 64 的倍数（本工程所有调用都满足）；
    不同种子得到不同录波，且整块重复使 3 MiB 数据可快速构造。
    """
    if nbytes % 2 != 0:
        raise ValueError("nbytes must be even")
    block = struct.pack("<%dh" % BLOCK_SAMPLES, *_block_values(seed))
    repeats, remainder = divmod(nbytes, len(block))
    return block * repeats + block[:remainder]


def pattern_extrema(seed: int) -> tuple[int, int, int]:
    """返回该种子录波的 ``(最小值, 最大值, 峰峰值)``。"""
    values = _block_values(seed)
    lo, hi = min(values), max(values)
    return lo, hi, hi - lo
