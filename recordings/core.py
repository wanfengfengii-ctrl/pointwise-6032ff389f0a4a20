"""山口泵站录波库：单进程多线程的录波批次存储。

公开接口（见 :func:`open`）：

* ``recordings.open(path)`` —— 打开或创建数据目录，返回 :class:`Store`。
* ``Store.commit(batch)`` —— 提交一个非空 ``{探头名: 录波字节}`` 批次，
  返回从 1 起的连续批号。
* ``Store.current()`` —— ``{探头名: (最新批号, 录波字节)}``。
* ``Store.pending()`` —— ``(确认水位, [(批号, 原批), ...])``，批号升序、
  全部在水位之后，包含已被新批次覆盖的录波。
* ``Store.ack(n)`` —— 确认至整数 ``n``，返回现行水位；单调不回退。
* ``Store.compact()`` —— 回收已无现行/补传用途的旧批磁盘占用。

所有公共方法均为线程安全；压实的磁盘删除工作在状态锁之外执行，
因此压实期间提交、读取、确认不会被磁盘 I/O 阻塞。
"""

from __future__ import annotations

import fcntl
import json
import os
import struct
import threading
import zlib
from collections.abc import Mapping
from typing import Any

__all__ = ["InvalidInput", "Store", "open_store"]

# 帧格式： magic(4) | version(1) | count(u32) | [name_len(u16) | name(utf8)
#         | data_len(u64) | data]... | crc32(u32)
_MAGIC = b"PWR1"
_VERSION = 1
_HEADER = struct.Struct("<4sBI")
_U16 = struct.Struct("<H")
_U64 = struct.Struct("<Q")
_U32 = struct.Struct("<I")
_CRC = struct.Struct("<I")
_BLOB_PREFIX = "b"
_BLOB_SUFFIX = ".rec"
_BLOB_NAME_RE = __import__("re").compile(r"^b(\d{8})\.rec$")
_WRITE_CHUNK = 1 << 20  # 1 MiB，分块写盘并作为故障注入点

# 进程内同一目录只保留一个 Store（单进程多线程共享句柄）。
_REGISTRY: dict[str, "Store"] = {}
_REGISTRY_GUARD = threading.Lock()


class InvalidInput(ValueError):
    """坏批次或非法水位时抛出；抛出后库状态保持不变。"""


def _fault(point: str) -> None:
    """测试用硬退出注入点：环境变量 ``PW_FAULT_POINT`` 命中时立即进程退出。

    模拟 ``kill -9`` 之类的强停：不做任何清理、不关闭文件。
    正常运行时该环境变量不存在，此函数为空操作。
    """
    if os.environ.get("PW_FAULT_POINT") == point:
        os._exit(137)


def encode_batch(batch: Mapping[str, bytes]) -> bytes:
    """把一个已校验的批次编码为带 CRC 的不可变帧。"""
    out = bytearray()
    out += _HEADER.pack(_MAGIC, _VERSION, len(batch))
    for name, data in batch.items():
        name_bytes = name.encode("utf-8")
        out += _U16.pack(len(name_bytes))
        out += name_bytes
        out += _U64.pack(len(data))
        out += data
    crc = zlib.crc32(bytes(out)) & 0xFFFFFFFF
    out += _CRC.pack(crc)
    return bytes(out)


def decode_blob(blob: bytes) -> dict[str, bytes]:
    """解码帧并严格校验长度与 CRC；任何不一致都抛 ``ValueError``。"""
    if len(blob) < _HEADER.size + _CRC.size:
        raise ValueError("blob too short")
    magic, version, count = _HEADER.unpack_from(blob, 0)
    if magic != _MAGIC or version != _VERSION:
        raise ValueError("bad frame header")
    pos = _HEADER.size
    result: dict[str, bytes] = {}
    for _ in range(count):
        if pos + _U16.size > len(blob):
            raise ValueError("truncated name length")
        (name_len,) = _U16.unpack_from(blob, pos)
        pos += _U16.size
        if pos + name_len + _U64.size > len(blob):
            raise ValueError("truncated name")
        name = blob[pos : pos + name_len].decode("utf-8")
        pos += name_len
        (data_len,) = _U64.unpack_from(blob, pos)
        pos += _U64.size
        if pos + data_len > len(blob):
            raise ValueError("truncated data")
        result[name] = bytes(blob[pos : pos + data_len])
        pos += data_len
    if pos + _CRC.size != len(blob):
        raise ValueError("trailing bytes or truncated crc")
    (stored_crc,) = _CRC.unpack_from(blob, pos)
    if (zlib.crc32(blob[:pos]) & 0xFFFFFFFF) != stored_crc:
        raise ValueError("crc mismatch")
    return result


def _validate_batch(batch: Any) -> dict[str, bytes]:
    """校验并规范化批次；任何非法输入抛 :class:`InvalidInput`。

    校验全程不触碰磁盘与状态，因此失败时调用方看到的状态不变。
    """
    if not isinstance(batch, Mapping) or len(batch) == 0:
        raise InvalidInput("batch must be a non-empty {probe_name: waveform_bytes} mapping")
    normalized: dict[str, bytes] = {}
    for name, value in batch.items():
        if not isinstance(name, str) or name == "":
            raise InvalidInput("probe name must be a non-empty string")
        name_len = len(name.encode("utf-8"))
        if name_len > 0xFFFF:
            raise InvalidInput("probe name is too long")
        if isinstance(value, bytes):
            data = value
        elif isinstance(value, (bytearray, memoryview)):
            data = bytes(value)
        else:
            raise InvalidInput(f"waveform for probe {name!r} must be bytes")
        if len(data) == 0:
            raise InvalidInput(f"waveform for probe {name!r} is empty")
        if len(data) % 2 != 0:
            raise InvalidInput(
                f"waveform for probe {name!r} has {len(data)} bytes; "
                "it must be a sequence of little-endian signed 16-bit samples (even length)"
            )
        normalized[name] = data
    return normalized


class Store:
    """一个数据目录上的录波存储句柄，可被多线程共享。"""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = os.path.abspath(os.fspath(path))
        self.batches_dir = os.path.join(self.path, "batches")
        self.tmp_dir = os.path.join(self.path, "tmp")
        self.meta_path = os.path.join(self.path, "meta.json")
        self.lock_path = os.path.join(self.path, "lock")

        os.makedirs(self.batches_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        # 跨进程互斥：强停（含 kill -9）后内核自动释放 flock。
        self._lock_fh = open(self.lock_path, "a+b")
        try:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self._lock_fh.close()
            raise RuntimeError(f"recordings directory is already open by another process: {self.path}") from exc

        # 保护 _last/_watermark/_batches 及全部公共读改写的一致性快照。
        self._rl = threading.RLock()
        self._closed = False
        self._watermark = 0
        self._last = 0
        self._batches: dict[int, dict[str, bytes]] = {}
        self._recover()

    # ------------------------------------------------------------------ paths
    def _blob_path(self, number: int) -> str:
        return os.path.join(self.batches_dir, f"{_BLOB_PREFIX}{number:08d}{_BLOB_SUFFIX}")

    @staticmethod
    def _fsync_dir(dirpath: str) -> None:
        try:
            fd = os.open(dirpath, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    # --------------------------------------------------------------- recovery
    def _recover(self) -> None:
        """强停重开后的恢复：清理暂存尾文件，认回完整批次，重建水位。"""
        # 1) 上次进程可能在写临时文件时被强停：暂存文件一律不可见、不占号。
        try:
            with os.scandir(self.tmp_dir) as it:
                for entry in it:
                    try:
                        if entry.is_file(follow_symlinks=False):
                            os.unlink(entry.path)
                    except FileNotFoundError:
                        pass
        except FileNotFoundError:
            os.makedirs(self.tmp_dir, exist_ok=True)

        # 2) 水位来自原子替换的 meta.json；损坏时按“全部待补传”安全处理。
        watermark = 0
        if os.path.exists(self.meta_path):
            try:
                with open(self.meta_path, "rb") as fh:
                    meta = json.loads(fh.read().decode("utf-8"))
                candidate = int(meta.get("watermark", 0))
                if candidate >= 0:
                    watermark = candidate
            except (OSError, ValueError, TypeError):
                watermark = 0

        # 3) 扫描正式批次文件；逐帧校验，坏尾批移除且不参与编号。
        batches: dict[int, dict[str, bytes]] = {}
        try:
            with os.scandir(self.batches_dir) as it:
                entries = list(it)
        except FileNotFoundError:
            entries = []
        for entry in entries:
            match = _BLOB_NAME_RE.match(entry.name)
            if not match or not entry.is_file(follow_symlinks=False):
                continue
            number = int(match.group(1))
            try:
                with open(entry.path, "rb") as fh:
                    blob = fh.read()
                batch = decode_blob(blob)
            except (OSError, ValueError, UnicodeDecodeError):
                # 半写/损坏的尾批：不可见，删除后下一号照常分配。
                try:
                    os.unlink(entry.path)
                except FileNotFoundError:
                    pass
                continue
            batches[number] = batch

        self._batches = batches
        self._last = max(batches, default=0)
        self._watermark = min(watermark, self._last) if self._last else 0

    # ------------------------------------------------------------------ meta
    def _write_watermark_locked(self, watermark: int) -> None:
        payload = json.dumps(
            {"version": 1, "watermark": watermark}, separators=(",", ":")
        ).encode("utf-8")
        tmp_path = os.path.join(
            self.tmp_dir, f"meta-{os.getpid()}-{threading.get_ident()}.tmp"
        )
        with open(tmp_path, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self.meta_path)
        self._fsync_dir(self.path)

    def _check_open_locked(self) -> None:
        if self._closed:
            raise RuntimeError("recordings store handle is closed")

    # -------------------------------------------------------------- public API
    def commit(self, batch: Mapping[str, bytes]) -> int:
        """提交一个批次，返回从 1 起的连续批号。

        批次先完整写入同目录临时文件并 fsync，再原子 rename 为正式批次，
        因此强停时未回执提交要么整批可见、要么整批不存在。
        """
        normalized = _validate_batch(batch)  # 校验失败不触碰任何状态
        with self._rl:
            self._check_open_locked()
            number = self._last + 1
            encoded = encode_batch(normalized)

            tmp_path = os.path.join(
                self.tmp_dir, f"commit-{number}-{threading.get_ident()}.tmp"
            )
            final_path = self._blob_path(number)

            with open(tmp_path, "wb") as fh:
                view = memoryview(encoded)
                for offset in range(0, len(encoded), _WRITE_CHUNK):
                    fh.write(view[offset : offset + _WRITE_CHUNK])
                    if offset == 0 and len(encoded) > _WRITE_CHUNK:
                        _fault("midwrite")
                fh.flush()
                os.fsync(fh.fileno())

            _fault("prerename")
            os.replace(tmp_path, final_path)  # 同文件系统原子改名 = 整批可见
            self._fsync_dir(self.batches_dir)
            _fault("postrename")

            # 持久化完成后才进入内存索引并返回批号。
            self._last = number
            self._batches[number] = normalized
            return number

    def current(self) -> dict[str, tuple[int, bytes]]:
        """返回 ``{探头名: (最新批号, 录波字节)}``。

        整个快照在同一把状态锁内建立，对应调用期间的同一时点。
        """
        with self._rl:
            self._check_open_locked()
            latest: dict[str, tuple[int, bytes]] = {}
            for number in sorted(self._batches):  # 升序遍历，新号覆盖旧号
                batch = self._batches[number]
                for name, data in batch.items():
                    latest[name] = (number, data)
            # 外层字典与元组均为本次调用新建；bytes 不可变，可安全共享。
            return {name: (number, data) for name, (number, data) in latest.items()}

    def pending(self) -> tuple[int, list[tuple[int, dict[str, bytes]]]]:
        """返回 ``(确认水位, 水位之后升序的 (批号, 原批) 列表)``。

        列表领全原批（含已被更新批次覆盖的录波）。水位与列表在同一临界区
        取样；与并发 ack/compact 重叠时，已取出的原批引用不会被截断。
        """
        with self._rl:
            self._check_open_locked()
            watermark = self._watermark
            items: list[tuple[int, dict[str, bytes]]] = []
            for number in sorted(self._batches):
                if number > watermark:
                    items.append((number, dict(self._batches[number])))
            return watermark, items

    def ack(self, n: int) -> int:
        """确认至整数 ``n``（``0 <= n <= 末批号``，空库末号为 0）。

        返回确认后的现行水位；重复/旧的确认不回退，现行值不变。
        """
        # bool 是 int 子类（True==1/False==0），按 Python 整数语义接受；
        # 真正的非整数（float/str/None 等）与越界值抛 InvalidInput。
        if not isinstance(n, int):
            raise InvalidInput(f"ack watermark must be an integer, got {type(n).__name__}")
        with self._rl:
            self._check_open_locked()
            if n < 0 or n > self._last:
                raise InvalidInput(f"ack watermark {n} out of range [0, {self._last}]")
            if n <= self._watermark:
                return self._watermark  # 旧确认重投：不回退、不写盘
            self._write_watermark_locked(n)  # 先持久化再生效，保证已回执确认不丢
            self._watermark = n
            return n

    def compact(self) -> int:
        """释放已无现行及补传用途的旧批占用，返回释放的字节数。

        判定（在状态锁内一次性计算计划并摘除内存索引）：
        批号 ``<= 水位``（不再需要补传）且不是任何探头的最新批
        （不再被 :meth:`current` 使用）。

        实际 unlink 在状态锁之外逐文件进行，因此磁盘工作（含测试用
        节流/慢速场景）不会阻塞 commit/current/pending/ack。
        """
        with self._rl:
            self._check_open_locked()
            latest_number_per_probe: dict[str, int] = {}
            for number, batch in self._batches.items():
                for name in batch:
                    old = latest_number_per_probe.get(name)
                    if old is None or number > old:
                        latest_number_per_probe[name] = number
            current_numbers = set(latest_number_per_probe.values())

            plan: list[tuple[int, str, int]] = []
            for number in sorted(self._batches):
                if number <= self._watermark and number not in current_numbers:
                    path = self._blob_path(number)
                    try:
                        size = os.path.getsize(path)
                    except OSError:
                        size = 0
                    plan.append((number, path, size))
                    del self._batches[number]  # 读快照已在锁内完成，可安全摘除

        # 磁盘工作放在锁外：其他线程的提交/读取/确认照常进行。
        delay = 0.0
        raw_delay = os.environ.get("PW_COMPACT_IO_DELAY")
        if raw_delay:
            try:
                delay = max(0.0, float(raw_delay))
            except ValueError:
                delay = 0.0

        freed = 0
        for _number, path, size in plan:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            else:
                freed += size
            if delay:
                import time

                time.sleep(delay)
        if plan:
            self._fsync_dir(self.batches_dir)
        return freed

    def close(self) -> None:
        """关闭句柄并释放目录锁；关闭后不可再用。"""
        with self._rl:
            if self._closed:
                return
            self._closed = True
        with _REGISTRY_GUARD:
            if _REGISTRY.get(self.path) is self:
                del _REGISTRY[self.path]
        try:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            self._lock_fh.close()
        except OSError:
            pass

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def open_store(path: str | os.PathLike[str]) -> Store:
    """打开或创建录波数据目录，返回共享的 :class:`Store` 句柄。

    同一进程内对同一绝对路径重复调用返回同一个句柄，便于多线程共享；
    不同进程并发打开同一目录会得到 ``RuntimeError``（flock 互斥）。
    """
    if isinstance(path, os.PathLike):
        path = os.fspath(path)
    absolute = os.path.abspath(path)
    with _REGISTRY_GUARD:
        existing = _REGISTRY.get(absolute)
        if existing is not None and not existing._closed:
            return existing
        store = Store(absolute)
        _REGISTRY[absolute] = store
        return store
