"""录波分析辅助：小端有符号 16 位样本的峰峰值复核。"""

from __future__ import annotations

import array
import sys

from .core import InvalidInput


def peak_to_peak(wave: bytes) -> int:
    """把录波字节按小端 signed int16 解码，返回 ``max(samples) - min(samples)``。

    输入必须是非空且字节数为偶数的 bytes-like（与提交校验一致）。
    """
    if isinstance(wave, (bytes, bytearray, memoryview)):
        raw = bytes(wave)
    else:
        raise InvalidInput("waveform must be bytes")
    if len(raw) == 0 or len(raw) % 2 != 0:
        raise InvalidInput(
            "waveform must be a non-empty little-endian signed 16-bit sample sequence"
        )
    samples = array.array("h")
    samples.frombytes(raw)
    if samples.itemsize != 2:  # 极端平台上 signed short 不是 16 位
        raise InvalidInput("platform signed short is not 16-bit")
    if sys.byteorder != "little":
        samples.byteswap()
    return int(max(samples)) - int(min(samples))


def sample_count(wave: bytes) -> int:
    """返回录波中的 int16 样本数。"""
    if len(wave) % 2 != 0:
        raise InvalidInput("waveform length must be even")
    return len(wave) // 2
