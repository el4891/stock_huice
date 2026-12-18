"""兼容层：对外仍提供 fetch_daily / market_name，实现已迁到仓库根目录的 stockdata 包。

缓存目录仍由本项目决定（源码为脚本目录，打包后为 exe 目录），保持原有位置不变。
"""

import os
import sys

# 源码运行时把仓库根目录加入 sys.path，便于导入共享的 stockdata 包；打包后该包已随 exe 收集
if not getattr(sys, 'frozen', False):
    _ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if _ROOT not in sys.path:
        sys.path.insert(0, _ROOT)

from stockdata import fetch_daily as _fetch_daily
from stockdata import market_name


def _base_dir():
    """程序目录：源码运行时为脚本目录，打包成 exe 后为 exe 所在目录（避免写入临时解包目录）。"""
    if getattr(sys, 'frozen', False):
        return os.path.dirname(os.path.abspath(sys.executable))
    return os.path.dirname(os.path.abspath(__file__))


# 缓存目录与脚本/exe 同级的 data_cache
CACHE_DIR = os.path.join(_base_dir(), 'data_cache')


def fetch_daily(symbol, start_date, end_date, market='auto', adjust='qfq', use_cache=True):
    """获取日线行情，缓存固定写入本项目的 data_cache。"""
    return _fetch_daily(symbol, start_date, end_date, market=market, adjust=adjust,
                        use_cache=use_cache, cache_dir=CACHE_DIR)
