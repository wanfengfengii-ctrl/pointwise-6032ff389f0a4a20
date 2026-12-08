"""山口泵站录波库（单进程多线程）。

典型用法::

    import recordings

    store = recordings.open("/var/lib/yamaguchi/recordings")
    number = store.commit({"1号泵": wave_bytes})
    latest = store.current()
    watermark, pending_batches = store.pending()
    store.ack(number)
    store.compact()
"""

from .analysis import peak_to_peak
from .core import InvalidInput, Store, open_store

# 对外的 recordings.open(path) 工厂；core 内部仍使用内置 open()。
open = open_store

__version__ = "1.0.0"

__all__ = [
    "open",
    "open_store",
    "Store",
    "InvalidInput",
    "peak_to_peak",
    "__version__",
]
