# 山口泵站录波库（recordings）

Python 单进程多线程录波采集与补传库。采录线程用 `commit` 逐批写入
`{探头名: 小端有符号 16 位样本字节}`；复核台重连后用 `pending` 逐批
领回原批并复算峰峰值；`ack` 推进确认水位；`compact` 回收已无现行与
补传用途的旧批。纯标准库实现，Python 3.10+。

## 运行清单 `.pointwise-runtime.json`

- `setup`: `[]`（无第三方依赖、无安装步骤）
- `verify`: `["python3", "-B", "verify.py"]` —— 实际核验，失败非零退出
- `demo`: `["python3", "-B", "demo.py"]` —— 真实业务演示

在仓库根目录执行：

```bash
python3 -B verify.py   # 全量核验（契约/并发/强停恢复/8 轮 3MiB/磁盘峰值）
python3 -B demo.py     # 业务演示
```

## 接口契约

```python
import recordings

store = recordings.open("/var/lib/yamaguchi/recordings")  # 打开或创建目录

n = store.commit({"1号泵": wave_bytes})
# n 为从 1 起的连续批号；batch 必须是非空映射，每个录波为非空、
# 偶数长度的小端 signed int16 字节序列；否则抛 recordings.InvalidInput，状态不变。

current = store.current()
# {"1号泵": (最新批号, 录波字节)}

watermark, batches = store.pending()
# watermark 为确认水位（初值 0）；batches 为水位之后按批号升序的
# [(批号, {探头名: 原录波字节}), ...]，领全原批，包括已被覆盖的录波。

watermark = store.ack(n)
# n 为整数且 0 <= n <= 末批号（空库末号 0）；非法抛 InvalidInput。
# 水位单调：重复/旧确认返回现行值，不回退、不写盘。

freed_bytes = store.compact()
# 删除“批号 <= 水位 且不是任一探头最新批”的批次文件并摘除内存索引，
# 返回释放字节数。压实的 unlink 在状态锁之外逐文件进行，
# 期间 commit/current/pending/ack 均可完成。

store.close()  # 或 with recordings.open(path) as store: ...
```

`InvalidInput` 同时覆盖坏批次与非法水位。

## 存储布局与崩溃一致性

```
<path>/
  lock                 # flock 跨进程互斥（强停后内核自动释放）
  meta.json            # {"version":1,"watermark":w}，临时文件+原子改名+fsync
  batches/
    b00000001.rec      # 一个批次一个不可变帧（魔数/版本/计数/长度前缀/CRC32）
    b00000002.rec
  tmp/                 # 提交暂存与 meta 临时文件；重开时清空
```

提交流程（全程持状态锁以保证编号连续）：

1. 先做全部输入校验，失败不触碰任何状态；
2. 分配 `last + 1`，分块写 `tmp/commit-<n>-<tid>.tmp`，`flush + fsync`；
3. `os.replace` 原子改名为 `batches/b<n>.rec` 并 fsync 目录 —— 整批可见；
4. 更新内存索引与末批号，返回 n。

因此强停（含 `kill -9`）后重开：

- 已返回成功的提交与已返回的 ack 均已 fsync 落盘，重开保留；
- 未回执提交要么是完整 `.rec`（整批有，CRC 校验通过后认回并续号），
  要么只有 `tmp/` 半写文件（恢复时删除，不可见、不占号）；
- 损坏/CRC 不符的尾批被移除且不参与编号；下一号始终是“最大完整批号 + 1”。

## 磁盘边界（原题验收场景）

`verify.py` 的第 4 节在同一目录跑 8 轮，每轮同一探头 5 批互不相同的
3 MiB 录波：前 4 批未确认时后台启动 `compact`，其间提交第 5 批；
复核 `pending` 全部原批并逐批用 `recordings.peak_to_peak` 重算峰峰值；
`ack(第5批)` 后再次 `compact` 回收。

单探头下任意时刻同目录的大文件至多为：未回收的 5 个在途/待补传批
（15 MiB）+ 提交第 5 批时的暂存文件或上一轮现行批（3 MiB），
加上帧与元数据开销，结构上峰值约 18.1 MiB；核验用后台线程每 4 ms
采样 `st_blocks`（含目录项）并扫描 `/proc/self/fd` 中“已删除仍打开”
的文件，断言峰值 ≤ 20 MiB。本库不做段重写式压实，因此不会产生
重写双倍空间；批次文件也不被长开 fd 持有，移除即释放。

## 测试钩子

- 环境变量 `PW_FAULT_POINT=midwrite|prerename|postrename`：在提交
  相应崩溃窗口调用 `os._exit(137)`，供 `verify.py` 的子进程恢复测试
  确定性复现强停窗口。
- 环境变量 `PW_COMPACT_IO_DELAY=<秒>`：压实每删除一个文件后节流，
  用于验证压实磁盘工作暂停/缓慢时其余操作的响应时限。

以上钩子仅在核验中由 `verify.py`/`crash_worker.py` 使用，正常使用不设置。

## 目录说明

```
recordings/          库包（core.py 存储引擎，analysis.py 峰峰值）
verify.py            注册的实际核验入口
demo.py              注册的演示入口
crash_worker.py      强停/崩溃恢复核验的子进程工人
wavetools.py         核验/演示共用的确定性录波生成
.pointwise-runtime.json  运行清单（version 1, kind cli）
.pointwise-run/     核验/演示运行时目录（自动清理，已 gitignore）
```
