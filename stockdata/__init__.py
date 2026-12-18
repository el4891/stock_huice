"""工程共用的数据接口封装：行情与财务报表，数据源 akshare。

业务代码从这里导入，不要直接 import akshare。
"""

from .quotes import fetch_daily, fetch_futures_daily, fetch_futures_minute
from .reports import fetch_indicator, fetch_statement
from .symbols import detect_market, market_name, normalize, to_em_symbol, to_sina_symbol

__all__ = [
    'detect_market',
    'fetch_daily',
    'fetch_futures_daily',
    'fetch_futures_minute',
    'fetch_indicator',
    'fetch_statement',
    'market_name',
    'normalize',
    'to_em_symbol',
    'to_sina_symbol',
]
