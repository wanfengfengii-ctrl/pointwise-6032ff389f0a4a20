#!/usr/bin/env python3
"""山口泵站录波库 —— 实际核验入口（`.pointwise-runtime.json` 的 verify）。

覆盖原题全部可核验条款：

1. API 契约：开库/建目录、坏批与非法水位抛 InvalidInput 且状态不变、
   批号从 1 连续、current/pending/ack 语义、旧确认不回退。
2. 单进程多线程：多线程并发提交批号无重复无缺口；重叠 ack/pending/compact
   下补传原批完整；压实磁盘工作被节流（模拟暂停/慢速）时四类操作仍按时完成。
3. 强停重开：三个精确崩溃窗口（半写尾文件/改名前/改名后）与真实 SIGKILL
   混沌；已回执提交与确认保留，半写尾批不可见且不占号。
4. 原题验收场景：同一目录 8 轮，每轮同一探头 5 批不同的 3 MiB 录波；
   前 4 批未确认时启动压实，其间提交第 5 批；复核 pending 原批并逐批
   重算峰峰值；确认至第 5 批后回收；全程落盘峰值 ≤ 20 MiB
   （含恢复、暂存、目录项及移除后仍被占用的文件）。

任一检查失败以非零码退出。
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import recordings  # noqa: E402
from recordings import InvalidInput, peak_to_peak  # noqa: E402
from wavetools import PROBE_NAME, pattern_extrema, pattern_wave  # noqa: E402

RUN_ROOT = os.path.join(ROOT, ".pointwise-run")
WORKER = os.path.join(ROOT, "crash_worker.py")
DISK_SAMPLER = os.path.join(ROOT, "disk_sampler.py")

MIB = 1024 * 1024
WAVE_BYTES = 3 * MIB
DISK_LIMIT = 20 * MIB
PROBE = PROBE_NAME

_checks_total = 0
_checks_failed = 0
_section_errors = 0


def expect(condition: bool, label: str) -> None:
    global _checks_total, _checks_failed
    _checks_total += 1
    if condition:
        print(f"    PASS  {label}")
    else:
        _checks_failed += 1
        print(f"    FAIL  {label}")


def section(title: str, fn) -> None:
    global _section_errors
    print(f"\n=== {title} ===")
    try:
        fn()
    except Exception:
        _section_errors += 1
        print(f"    ERROR  本节抛出未捕获异常：")
        traceback.print_exc()


def new_dir(prefix: str) -> str:
    return tempfile.mkdtemp(prefix=prefix, dir=RUN_ROOT)


# --------------------------------------------------------------------- 磁盘计量
def measure_dir_usage(path: str, scan_deleted: bool = True) -> tuple[int, int]:
    """返回 (目录内文件+目录的已分配字节, 本进程已删除但仍打开的文件字节)。"""
    allocated = 0

    def walk(dirpath: str) -> None:
        nonlocal allocated
        try:
            allocated += os.stat(dirpath).st_blocks * 512
            with os.scandir(dirpath) as it:
                entries = list(it)
        except OSError:
            return
        for entry in entries:
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            allocated += st.st_blocks * 512
            if entry.is_dir(follow_symlinks=False):
                walk(entry.path)

    walk(path)
    deleted_open = 0
    if scan_deleted:
        fd_dir = "/proc/self/fd"
        try:
            fds = os.listdir(fd_dir)
        except OSError:
            fds = []
        path_abs = os.path.abspath(path)
        for fd in fds:
            try:
                target = os.readlink(os.path.join(fd_dir, fd))
            except OSError:
                continue
            if "(deleted)" not in target:
                continue
            real = target.split(" (deleted)", 1)[0]
            if os.path.abspath(real).startswith(path_abs):
                try:
                    deleted_open += os.fstat(int(fd)).st_blocks * 512
                except OSError:
                    pass
    return allocated, deleted_open


class DiskMeter(threading.Thread):
    """高频采样数据目录落盘占用峰值（含删除后仍占用的打开文件）。"""

    def __init__(self, path: str, interval: float = 0.0002):
        super().__init__(name="disk-meter", daemon=True)
        self.path = path
        self.interval = interval
        self._stop_event = threading.Event()
        self.peak = 0
        self.peak_deleted = 0
        self.samples = 0

    def run(self) -> None:
        tick = 0
        while not self._stop_event.is_set():
            # /proc 扫描较重，每 25 个采样做一次；块计量每轮都做。
            used, deleted = measure_dir_usage(self.path, scan_deleted=(tick % 25 == 0))
            tick += 1
            self.samples += 1
            total = used + deleted
            if total > self.peak:
                self.peak = total
                self.peak_deleted = deleted
            if self.interval:
                self._stop_event.wait(self.interval)

    def sample_now(self) -> int:
        used, deleted = measure_dir_usage(self.path)
        total = used + deleted
        self.peak = max(self.peak, total)
        self.peak_deleted = max(self.peak_deleted, deleted)
        return total

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=5)


# ------------------------------------------------------------- 1. 契约与校验
def test_contract() -> None:
    d = new_dir("contract-")
    store = recordings.open(d)

    expect(store.pending() == (0, []), "空库 pending() == (0, [])")
    expect(store.current() == {}, "空库 current() == {}")
    expect(store.ack(0) == 0, "空库 ack(0) 返回水位 0")

    bad_batches = [
        None,
        {},
        [],
        "not-a-dict",
        {"p": b""},                 # 空录波
        {"p": b"\x00"},             # 奇数字节，不是 int16 序列
        {"p": "wave"},              # 非字节
        {1: b"\x00\x00"},           # 探头名非字符串
        {"": b"\x00\x00"},          # 空探头名
        {"p": bytearray()},         # 空 bytearray
    ]
    for bad in bad_batches:
        try:
            store.commit(bad)  # type: ignore[arg-type]
            expect(False, f"坏批被接受: {bad!r}")
        except InvalidInput:
            expect(True, f"坏批抛 InvalidInput: {bad!r}")
        except Exception as exc:  # noqa: BLE001
            expect(False, f"坏批抛了 {type(exc).__name__} 而非 InvalidInput: {bad!r}")

    expect(store.pending() == (0, []), "坏批后 pending 状态不变")
    expect(store.current() == {}, "坏批后 current 状态不变")

    for bad_n in (-1, 1, 2, 100, 1.0, 1.5, "0", None, [0]):
        try:
            store.ack(bad_n)  # type: ignore[arg-type]
            expect(False, f"非法水位被接受: {bad_n!r}")
        except InvalidInput:
            expect(True, f"非法水位抛 InvalidInput: ack({bad_n!r})")
        except Exception as exc:  # noqa: BLE001
            expect(False, f"非法水位抛了 {type(exc).__name__}: ack({bad_n!r})")
    expect(store.ack(0) == 0, "非法水位后现行水位仍为 0")

    # 正常两批，含同探头覆盖与多探头。
    b1 = {"a": struct_pack_samples([1, 2])}
    b2 = {"a": struct_pack_samples([-1, 0]), "b": struct_pack_samples([16])}
    b3 = {"a": struct_pack_samples([7])}
    n1 = store.commit(b1)
    expect(n1 == 1, f"首批批号为 1（实际 {n1}）")
    n2 = store.commit(b2)
    expect(n2 == 2, f"第二批批号为 2（实际 {n2}）")

    # 坏批不占号、不改状态：下一个成功提交仍是 3。
    try:
        store.commit({"a": b""})
    except InvalidInput:
        pass
    n3 = store.commit(b3)
    expect(n3 == 3, f"坏批不消耗批号，下一号为 3（实际 {n3}）")

    cur = store.current()
    expect(set(cur.keys()) == {"a", "b"}, f"current 含全部探头（实际 {sorted(cur)}）")
    expect(cur["a"] == (3, b3["a"]), "current['a'] 指向最新批 3 且字节原样")
    expect(cur["b"] == (2, b2["b"]), "current['b'] 指向其最新批 2 且字节原样")

    wm, items = store.pending()
    expect(wm == 0 and [n for n, _ in items] == [1, 2, 3], "pending 初始升序返回 1..3")
    expect(items[0][1] == b1, "pending 领回第 1 批原批（含已被覆盖的 a）")
    expect(items[1][1] == b2, "pending 领回第 2 批原批（多探头完整）")

    expect(store.ack(1) == 1, "ack(1) 返回 1")
    expect(store.ack(1) == 1, "重复 ack(1) 重投返回现行值 1")
    expect(store.ack(0) == 1, "旧确认 ack(0) 不回退，仍为 1")
    expect(store.pending()[0] == 1, "水位确认为 1")
    _, items = store.pending()
    expect([n for n, _ in items] == [2, 3], "水位后只剩 2、3 批")
    expect(items[0][1] == b2 and items[1][1] == b3,
           "水位后原批内容完整")

    freed = store.compact()
    expect(freed > 0, f"compact 回收了旧批占用（{freed} 字节）")
    expect(not os.path.exists(os.path.join(d, "batches", "b00000001.rec")),
           "已确认且非现行的第 1 批文件被移除")
    expect(os.path.exists(os.path.join(d, "batches", "b00000002.rec")),
           "第 2 批含探头 b 的现行最新值，保留")
    expect(store.current()["a"][0] == 3, "压实后 current 不受影响（a=批3）")
    expect(store.current()["b"] == (2, b2["b"]), "压实后 current['b'] 原样可取")
    expect(store.pending() == (1, [(2, b2), (3, b3)]),
           "压实后 pending 仍完整")

    expect(store.ack(3) == 3, "ack(3) 确认到末批")
    store.compact()
    expect(store.pending() == (3, []), "全部确认并压实后 pending 为空")
    expect(store.current()["a"] == (3, b3["a"]),
           "末批作为现行数据始终保留")
    store.close()

    # 空目录路径自动创建。
    d2 = os.path.join(RUN_ROOT, "auto-create", "nested", "data")
    s2 = recordings.open(d2)
    expect(os.path.isdir(d2) and os.path.isdir(os.path.join(d2, "batches")),
           "open 自动创建数据目录结构")
    expect(s2.pending() == (0, []), "新目录空 pending")
    expect(s2.ack(False) == 0, "ack(False) 按整数 0 处理并返回水位 0")
    try:
        s2.ack(True)  # True == 1，但空库末号为 0，越界
        expect(False, "空库 ack(True)（按 1）越界应抛 InvalidInput")
    except InvalidInput:
        expect(True, "空库 ack(True) 按 1 越界抛 InvalidInput")
    s2.close()


def struct_pack_samples(values: list[int]) -> bytes:
    import struct

    return struct.pack("<%dh" % len(values), *values)


# ------------------------------------------------------------- 2. 多线程并发
def test_concurrency() -> None:
    d = new_dir("concurrency-")
    store = recordings.open(d)
    known: dict[int, tuple[str, bytes]] = {}
    known_lock = threading.Lock()
    errors: list[BaseException] = []
    numbers: list[int] = []
    numbers_lock = threading.Lock()

    # 阶段 A：12 线程 × 20 批，三个探头交错提交。
    n_threads, per_thread = 12, 20

    def committer(tid: int) -> None:
        try:
            probe = f"probe-{tid % 3}"
            for i in range(per_thread):
                data = pattern_wave(5000 + tid * 100 + i, 4096)
                n = store.commit({probe: data})
                with known_lock:
                    known[n] = (probe, data)
                with numbers_lock:
                    numbers.append(n)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=committer, args=(t,)) for t in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    expect(not errors, f"并发提交线程无异常（{len(errors)} 个）")
    expect(sorted(numbers) == list(range(1, n_threads * per_thread + 1)),
           f"{n_threads * per_thread} 个并发提交得到从 1 起的连续无重复批号")

    wm, items = store.pending()
    expect(wm == 0 and len(items) == n_threads * per_thread, "并发后 pending 领全部批次")
    ok_payload = True
    for n, batch in items:
        probe, data = known[n]
        if batch.get(probe) != data:
            ok_payload = False
    expect(ok_payload, "并发提交的每批原批字节与提交时完全一致")

    cur = store.current()
    expect(set(cur) == {"probe-0", "probe-1", "probe-2"}, "三个探头均有 current")
    ok_cur = True
    for probe, (n, data) in cur.items():
        if known[n][0] != probe or known[n][1] != data:
            ok_cur = False
    expect(ok_cur, "current 指向每个探头的真实最新批且字节一致")

    # 阶段 B：重叠 ack / pending / compact / 新提交 的混合负载。
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            try:
                w, its = store.pending()
                nums = [n for n, _ in its]
                if nums != sorted(nums) or any(n <= w for n in nums):
                    errors.append(AssertionError(f"pending 快照不变量破坏 wm={w} nums={nums[:5]}"))
                for n, batch in its:
                    rec = known.get(n)
                    if rec is not None and batch.get(rec[0]) != rec[1]:
                        errors.append(AssertionError(f"批次 {n} 原批在并发中被截断/改写"))
                c = store.current()
                for _p, (n, data) in c.items():
                    rec = known.get(n)
                    if rec is not None and rec[1] != data:
                        errors.append(AssertionError(f"current 批次 {n} 字节不一致"))
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

    def acker() -> None:
        try:
            for n in range(1, n_threads * per_thread + 1):
                store.ack(n)
                time.sleep(0.001)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def compactor() -> None:
        while not stop.is_set():
            try:
                store.compact()
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            time.sleep(0.005)

    def extra_committer(tid: int) -> None:
        try:
            probe = f"probe-{tid % 3}"
            for i in range(10):
                data = pattern_wave(9000 + tid * 31 + i, 2048)
                n = store.commit({probe: data})
                with known_lock:
                    known[n] = (probe, data)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    readers = [threading.Thread(target=reader, name=f"reader-{i}") for i in range(2)]
    ack_thread = threading.Thread(target=acker, name="acker")
    compact_thread = threading.Thread(target=compactor, name="compactor")
    extra_threads = [threading.Thread(target=extra_committer, args=(t,)) for t in range(4)]

    for t in readers + [ack_thread, compact_thread] + extra_threads:
        t.start()
    for t in extra_threads:
        t.join(timeout=60)
    ack_thread.join(timeout=30)
    time.sleep(0.5)  # 让读者与压实再跑一段重叠窗口
    stop.set()
    for t in readers:
        t.join(timeout=10)
    compact_thread.join(timeout=10)

    expect(not errors, f"混合并发负载无不变量破坏/异常（{len(errors)} 个）")
    if errors:
        traceback.print_exception(type(errors[0]), errors[0], errors[0].__traceback__)

    max_n = max(known)
    expect(store.ack(max_n) == max_n, f"混合负载后可确认至末批 {max_n}")
    store.compact()
    w, its = store.pending()
    expect(w == max_n and its == [], "全部确认压实后 pending 清空且水位正确")
    for probe, (n, data) in store.current().items():
        expect(known[n][1] == data, f"最终 current[{probe}] 为最新原批")
    store.close()

    # 阶段 C：压实磁盘工作被节流（模拟暂停/慢速 I/O）时，四操作按时完成。
    test_compaction_responsiveness(new_dir("compact-latency-"))


def test_compaction_responsiveness(d: str) -> None:
    store = recordings.open(d)
    for n in range(1, 201):
        store.commit({PROBE: pattern_wave(7000 + n, 4096)})
    expect(store.ack(150) == 150, "响应测试：先确认至 150")

    os.environ["PW_COMPACT_IO_DELAY"] = "0.02"  # 每个待删文件后节流 20ms
    compact_errors: list[BaseException] = []

    def slow_compact() -> None:
        try:
            store.compact()  # 计划含 1..150 中除现行外的约 150 个文件 ≈ 3s 磁盘窗口
        except BaseException as exc:  # noqa: BLE001
            compact_errors.append(exc)

    ct = threading.Thread(target=slow_compact, name="slow-compact")
    ct.start()
    try:
        time.sleep(0.25)  # 确保压实已进入锁外删除/节流阶段

        latencies: dict[str, float] = {}
        t0 = time.perf_counter()
        n_commit = store.commit({PROBE: pattern_wave(424242, 4096)})
        latencies["commit"] = time.perf_counter() - t0

        t0 = time.perf_counter()
        cur = store.current()
        latencies["current"] = time.perf_counter() - t0

        t0 = time.perf_counter()
        wm_before, pending_before = store.pending()
        latencies["pending"] = time.perf_counter() - t0

        t0 = time.perf_counter()
        wm_ack = store.ack(151)
        latencies["ack"] = time.perf_counter() - t0

        ct.join(timeout=30)
    finally:
        os.environ.pop("PW_COMPACT_IO_DELAY", None)

    expect(not compact_errors, "节流压实线程无异常")
    expect(n_commit == 201, f"压实期间提交得到连续新号 201（实际 {n_commit}）")
    expect(cur[PROBE] == (201, pattern_wave(424242, 4096)),
           "压实期间 current 立即指向刚提交的第 201 批且字节一致")
    expect(wm_before == 150 and all(n > 150 for n, _ in pending_before),
           "压实期间 pending 快照水位与列表一致")
    expect(wm_ack == 151, "压实期间 ack(151) 立即生效")
    for name, dt in latencies.items():
        expect(dt < 2.0, f"压实磁盘工作期间 {name} 耗时 {dt * 1000:.1f}ms < 2000ms")
    store.close()


# ------------------------------------------------------------- 3. 强停与恢复
def run_worker(d: str, mode: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-B", WORKER, d, mode],
        capture_output=True,
        timeout=120,
    )


def test_crash_recovery() -> None:
    # 3.1 三个确定性崩溃窗口。
    for point, partial_check in (
        ("midwrite", "midwrite"),
        ("prerename", "prerename"),
        ("postrename", "postrename"),
    ):
        d = new_dir(f"crash-{point}-")
        proc = run_worker(d, f"fault-{point}")
        expect(proc.returncode == 137,
               f"[{point}] 工人以硬退出码 137 结束（实际 {proc.returncode}）；"
               f"stderr={proc.stderr.decode('utf-8', 'replace')[-300:]}")

        tmp_files = os.listdir(os.path.join(d, "tmp")) if os.path.isdir(os.path.join(d, "tmp")) else []
        blob_files = os.listdir(os.path.join(d, "batches")) if os.path.isdir(os.path.join(d, "batches")) else []
        target_blob = "b00000002.rec"

        if partial_check == "midwrite":
            expect(len(tmp_files) == 1, f"[midwrite] 留下 1 个半写暂存文件（{tmp_files}）")
            if tmp_files:
                size = os.path.getsize(os.path.join(d, "tmp", tmp_files[0]))
                expect(0 < size < 16 * MIB, f"[midwrite] 尾批仅写了一部分（{size} 字节）")
            expect(target_blob not in blob_files, "[midwrite] 半写尾批不可见为正式批")
        elif partial_check == "prerename":
            expect(len(tmp_files) == 1 and os.path.getsize(os.path.join(d, "tmp", tmp_files[0])) > 15 * MIB,
                   f"[prerename] 完整暂存文件存在但未改名（{tmp_files}）")
            expect(target_blob not in blob_files, "[prerename] 改名前强停，第 2 批不可见")
        else:
            expect(target_blob in blob_files and os.path.getsize(os.path.join(d, "batches", target_blob)) > 15 * MIB,
                   "[postrename] 整批已原子落盘为 b00000002.rec")
            expect(tmp_files == [], "[postrename] 暂存文件已改名消失")

        # 重开：恢复 + 语义。
        store = recordings.open(d)
        if point in ("midwrite", "prerename"):
            expect(os.listdir(os.path.join(d, "tmp")) == [], f"[{point}] 重开清理暂存")
            wm, items = store.pending()
            expect(wm == 0 and [n for n, _ in items] == [1],
                   f"[{point}] 半写尾批不占号，只保留已回执的第 1 批（wm={wm}, nums={[n for n,_ in items]}）")
            expect(items[0][1] == {PROBE: pattern_wave(10, 1024)},
                   f"[{point}] 第 1 批原批完整")
            nxt = store.commit({PROBE: pattern_wave(11, 512)})
            expect(nxt == 2, f"[{point}] 恢复后下一批仍分配 2 号（实际 {nxt}）")
        else:
            wm, items = store.pending()
            expect(wm == 0 and [n for n, _ in items] == [1, 2],
                   f"[postrename] 改名后强停的完整批次被认回（nums={[n for n,_ in items]}）")
            expect(items[1][1] == {PROBE: pattern_wave(99, 16 * MIB)},
                   "[postrename] 未回执但整批已落盘的提交整批存在且字节完整")
            nxt = store.commit({PROBE: pattern_wave(12, 512)})
            expect(nxt == 3, f"[postrename] 批号续接为 3（实际 {nxt}）")
        store.close()
        shutil.rmtree(d, ignore_errors=True)

    # 3.2 正常回执 + 确认后强退式重开（durable 工人正常退出，父进程再重开）。
    d = new_dir("crash-durable-")
    proc = run_worker(d, "durable")
    expect(proc.returncode == 0 and b"WORKER_DURABLE_OK" in proc.stdout,
           f"[durable] 工人成功完成（rc={proc.returncode}）")
    store = recordings.open(d)
    expect(store.pending() == (1, [(2, {PROBE: pattern_wave(20, 2048)})]),
           "[durable] 重开后已回执确认(ack=1)保留，第 2 批待补传且原批完整")
    expect(store.current()[PROBE] == (2, pattern_wave(20, 2048)),
           "[durable] 重开后 current 正确")
    expect(store.ack(1) == 1, "[durable] 旧确认重投不回退")
    expect(store.ack(2) == 2, "[durable] 重开后可继续确认")
    store.close()
    store2 = recordings.open(d)
    expect(store2.pending() == (2, []), "[durable] 再次重开确认水位 2 已持久化")
    expect(store2.commit({PROBE: pattern_wave(30, 512)}) == 3, "[durable] 跨重开批号连续到 3")
    store2.close()
    shutil.rmtree(d, ignore_errors=True)

    # 3.3 真实 SIGKILL 混沌：写一批杀一次，再重开校验前缀连续与载荷。
    d = new_dir("crash-killloop-")
    proc = subprocess.Popen(
        [sys.executable, "-B", WORKER, d, "killloop"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    time.sleep(0.35)
    proc.kill()
    _out, err = proc.communicate(timeout=30)
    expect(proc.returncode == -9, f"[killloop] 工人被 SIGKILL（returncode={proc.returncode}）")

    store = recordings.open(d)  # 触发恢复
    wm, items = store.pending()
    nums = [n for n, _ in items]
    expect(wm == 0 and nums == list(range(1, len(nums) + 1)),
           f"[killloop] 恢复后正式批为从 1 连续前缀（共 {len(nums)} 批）")
    payload_ok = all(
        batch[PROBE] == pattern_wave(1000 + (n - 1), 64 * 1024) for n, batch in items
    )
    expect(payload_ok, "[killloop] 每个可见批次载荷与生成规则逐字节一致（无半写污染）")
    last = nums[-1] if nums else 0
    expect(store.commit({PROBE: pattern_wave(777, 4096)}) == last + 1,
           f"[killloop] 恢复后下一号为末号+1={last + 1}")
    expect(store.ack(last + 1) == last + 1, "[killloop] 恢复后确认可用")
    store.compact()
    store.close()
    shutil.rmtree(d, ignore_errors=True)


# ------------------------------------------------------------- 4. 八轮验收场景
def test_eight_round_scenario() -> None:
    d = new_dir("scenario8-")
    meter = DiskMeter(d)
    meter.start()
    # 独立进程高频采样块占用峰值（避免与核验线程争 GIL 漏掉暂存瞬时）。
    sampler_json = os.path.join(RUN_ROOT, "disk-sampler.json")
    sampler_marker = os.path.join(RUN_ROOT, "disk-sampler.stop")
    for p in (sampler_json, sampler_marker):
        try:
            os.remove(p)
        except FileNotFoundError:
            pass
    sampler_proc = subprocess.Popen(
        [sys.executable, "-B", DISK_SAMPLER, d, sampler_json, sampler_marker],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    store = recordings.open(d)
    p2p_rows: list[tuple[int, int, int]] = []
    compact_errors: list[BaseException] = []

    try:
        for r in range(1, 9):
            base = 5 * (r - 1)
            waves: dict[int, bytes] = {}
            extrema: dict[int, tuple[int, int, int]] = {}
            for k in range(1, 6):
                seed = r * 1000 + k
                waves[k] = pattern_wave(seed, WAVE_BYTES)
                extrema[k] = pattern_extrema(seed)
                expect(len(waves[k]) == WAVE_BYTES, f"R{r}B{k} 录波恰为 3 MiB")

            # 前 4 批未确认。
            for k in range(1, 5):
                n = store.commit({PROBE: waves[k]})
                expect(n == base + k, f"第 {r} 轮第 {k} 批批号={base + k}（实际 {n}）")

            # 前 4 批未确认时启动压实（后台线程，磁盘工作与第 5 批提交重叠）。
            def compact_job() -> None:
                try:
                    store.compact()
                except BaseException as exc:  # noqa: BLE001
                    compact_errors.append(exc)

            ct = threading.Thread(target=compact_job, name=f"compact-r{r}")
            ct.start()

            # 压实进行中提交第 5 批。
            n5 = store.commit({PROBE: waves[5]})
            expect(n5 == base + 5, f"第 {r} 轮压实期间提交第 5 批批号={base + 5}（实际 {n5}）")
            ct.join(timeout=30)
            expect(not ct.is_alive(), f"第 {r} 轮后台压实完成")
            expect(not compact_errors, f"第 {r} 轮压实无异常（{compact_errors[-1:]!r}）")
            meter.sample_now()

            # 复核台：重连式读取 pending 原批，逐批重算峰峰值。
            wm, pending_items = store.pending()
            expect(wm == base, f"第 {r} 轮复核时水位={base}（实际 {wm}）")
            expect([n for n, _ in pending_items] == [base + k for k in range(1, 6)],
                   f"第 {r} 轮 pending 恰为升序 5 批（实际 {[n for n,_ in pending_items]}）")
            round_p2p: list[int] = []
            for n, batch in pending_items:
                k = n - base
                data = batch[PROBE]
                expect(data == waves[k], f"R{r}B{k} pending 原批与提交字节完全一致（含被覆盖前批）")
                p2p = peak_to_peak(data)
                lo, hi, expected_p2p = extrema[k]
                expect(p2p == expected_p2p,
                       f"R{r}B{k} 峰峰值复核 {p2p} == 期望 {expected_p2p}（样本范围 [{lo},{hi}]）")
                round_p2p.append(p2p)
                p2p_rows.append((r, n, p2p))
            print(f"    第 {r} 轮峰峰值: " + ", ".join(str(v) for v in round_p2p))

            cur = store.current()
            expect(PROBE in cur, f"第 {r} 轮 current 含探头")
            expect(cur[PROBE] == (base + 5, waves[5]),
                   f"第 {r} 轮 current 指向第 5 批且 3 MiB 字节一致")

            # 确认至第 5 批；旧确认重投不回退。
            expect(store.ack(base + 5) == base + 5, f"第 {r} 轮 ack 至 {base + 5}")
            expect(store.ack(base + 3) == base + 5, "旧确认重投水位不回退")

            # 确认后回收：旧批释放，第 5 批作为现行保留。
            freed = store.compact()
            expect(freed > 0, f"第 {r} 轮回收释放旧批磁盘（{freed / MIB:.1f} MiB）")
            wm2, pend2 = store.pending()
            expect(wm2 == base + 5 and pend2 == [], f"第 {r} 轮回收后 pending 为空（wm={wm2}）")
            cur2 = store.current()
            expect(cur2[PROBE] == (base + 5, waves[5]),
                   f"第 {r} 轮回收后 current 第 5 批仍可读取")
            meter.sample_now()

        # 八轮后模拟复核台/采录侧重开：已回执提交与确认全部保留。
        store.close()
        store = recordings.open(d)
        wm, pend = store.pending()
        expect(wm == 40 and pend == [], f"八轮后重开水位=40 且无待补传（wm={wm}, n={len(pend)}）")
        cur = store.current()
        expect(cur[PROBE][0] == 40 and cur[PROBE][1] == waves[5],
               "八轮后重开 current 仍为第 40 批（第 8 轮第 5 批）3 MiB 原样")
        expect(store.ack(40) == 40, "重开后 ack(40) 幂等")
        store.close()

        meter.sample_now()
        inproc_peak = meter.peak
        final_used, final_deleted = measure_dir_usage(d)

        # 停止外部采样器并读取其峰值。
        with open(sampler_marker, "w", encoding="utf-8") as fh:
            fh.write("1")
        sampler_proc.wait(timeout=15)
        ext_peak = 0
        ext_samples = 0
        if os.path.exists(sampler_json):
            with open(sampler_json, "r", encoding="utf-8") as fh:
                sampler_info = json.load(fh)
            ext_peak = int(sampler_info.get("peak", 0))
            ext_samples = int(sampler_info.get("samples", 0))

        observed_peak = max(inproc_peak, ext_peak)
        expect(observed_peak <= DISK_LIMIT,
               f"落盘峰值 {observed_peak / MIB:.3f} MiB ≤ 20 MiB"
               f"（外部采样 {ext_samples} 次峰值 {ext_peak / MIB:.3f} MiB；"
               f"进程内采样 {meter.samples} 次峰值 {inproc_peak / MIB:.3f} MiB；"
               f"删除后仍占用峰值 {meter.peak_deleted / MIB:.3f} MiB）")
        expect(final_deleted == 0, f"无移除后仍被占用的批次文件（{final_deleted} 字节）")
        print(f"\n    磁盘计量：观测峰值 {observed_peak / MIB:.3f} MiB / 限额 20.000 MiB"
              f"（外部 {ext_peak / MIB:.3f}，进程内 {inproc_peak / MIB:.3f}）；"
              f"结束时目录占用 {final_used / MIB:.3f} MiB；复核峰峰值记录 {len(p2p_rows)} 条")
    finally:
        try:
            with open(sampler_marker, "w", encoding="utf-8") as fh:
                fh.write("1")
            sampler_proc.wait(timeout=10)
        except Exception:  # noqa: BLE001
            try:
                sampler_proc.kill()
            except Exception:  # noqa: BLE001
                pass
        try:
            store.close()
        except Exception:  # noqa: BLE001
            pass
        meter.stop()
        # 成功才清理大目录；失败保留现场供排查。
        if _checks_failed == 0 and _section_errors == 0:
            shutil.rmtree(d, ignore_errors=True)
        else:
            print(f"    （保留现场目录: {d}）")


def main() -> int:
    print("山口泵站录波库核验  root=" + ROOT)
    print(f"Python {sys.version.split()[0]}; 3 MiB 波形 × 40 批; 磁盘限额 {DISK_LIMIT / MIB:.0f} MiB")
    shutil.rmtree(RUN_ROOT, ignore_errors=True)
    os.makedirs(RUN_ROOT, exist_ok=True)

    section("1/5  API 契约、输入校验与状态不变", test_contract)
    section("2/5  多线程并发与压实期间响应", test_concurrency)
    section("3/5  强停、半写尾批与重开恢复", test_crash_recovery)
    section("4/5  同一目录 8 轮 × 5 批 × 3 MiB 验收", test_eight_round_scenario)

    print("\n" + "=" * 72)
    print(f"检查项 {_checks_total} 个，失败 {_checks_failed} 个，异常小节 {_section_errors} 个")
    if _checks_failed == 0 and _section_errors == 0:
        print("VERIFY PASSED：全部核验通过")
        # 清理本次运行根（若各场景已自删，这里删除空壳）。
        shutil.rmtree(RUN_ROOT, ignore_errors=True)
        return 0
    print("VERIFY FAILED：存在失败检查")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
