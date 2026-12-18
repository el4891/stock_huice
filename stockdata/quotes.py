"""行情获取：A 股 / 港股日线（带 CSV 缓存）与期货日线 / 分钟线。

对外主接口：
    fetch_daily(symbol, start_date, end_date, market='auto', adjust='qfq',
                use_cache=True, cache_dir=None)
    返回 (DataFrame, 规范化代码, 实际市场)，列统一为
    datetime/open/high/low/close/volume。

缓存目录由调用方传入（各项目自己的 data_cache），本模块不决定存放位置。
"""

import os

import pandas as pd

from . import ak_api
from .symbols import normalize

# akshare 返回的中文（或新浪的 date）列名 -> 统一使用的列名
COLUMN_MAP = {
    '日期': 'datetime',
    'date': 'datetime',
    '开盘': 'open',
    '最高': 'high',
    '最低': 'low',
    '收盘': 'close',
    '成交量': 'volume',
}

REQUIRED_COLUMNS = ['datetime', 'open', 'high', 'low', 'close', 'volume']

VALID_ADJUST = {'qfq': '前复权', 'hfq': '后复权', '': '不复权'}


def _format_date(value):
    """把日期统一为 akshare 需要的 YYYYMMDD。"""
    return pd.Timestamp(value).strftime('%Y%m%d')


def _cache_path(cache_dir, code, market, start, end, adjust):
    """缓存文件名包含代码、市场、区间与复权方式，避免不同参数互相串用。"""
    adjust_key = adjust or 'none'
    return os.path.join(cache_dir, '%s_%s_%s_%s_%s.csv' % (market, code, start, end, adjust_key))


def _normalize_quotes(raw):
    """列名归一为 REQUIRED_COLUMNS，按时间排序去重。"""
    df = raw.rename(columns=COLUMN_MAP)
    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError('行情数据缺少字段：%s' % '、'.join(missing))

    df = df[REQUIRED_COLUMNS].copy()
    df['datetime'] = pd.to_datetime(df['datetime'])
    return df.sort_values('datetime').drop_duplicates('datetime').reset_index(drop=True)


def fetch_daily(symbol, start_date, end_date, market='auto', adjust='qfq',
                use_cache=True, cache_dir=None):
    """获取日线行情。

    参数：
        symbol      证券代码，A 股 6 位、港股 5 位
        start_date  开始日期，支持 'YYYY-MM-DD' 字符串
        end_date    结束日期
        market      'auto' / 'A' / 'HK'
        adjust      'qfq' / 'hfq' / ''（不复权）
        use_cache   是否优先读取本地缓存
        cache_dir   缓存目录，None 时使用当前目录下的 data_cache

    返回：(DataFrame, 规范化代码, 市场)
    """
    code, real_market = normalize(symbol, market)
    start = _format_date(start_date)
    end = _format_date(end_date)
    if start > end:
        raise ValueError('开始日期不能晚于结束日期')

    adjust = str(adjust or '').lower()
    if adjust not in VALID_ADJUST:
        raise ValueError('复权方式无效：%s' % adjust)

    cache_dir = cache_dir or os.path.join(os.getcwd(), 'data_cache')
    cache_file = _cache_path(cache_dir, code, real_market, start, end, adjust)

    if use_cache and os.path.exists(cache_file):
        df = pd.read_csv(cache_file, parse_dates=['datetime'])
    else:
        try:
            if real_market == 'A':
                raw = ak_api.daily_a(code, start, end, adjust)
            else:
                raw = ak_api.daily_hk(code, start, end, adjust)
        except Exception as exc:
            raise RuntimeError('获取 %s 行情失败：%s' % (code, exc)) from exc

        if raw is None or raw.empty:
            raise ValueError('未获取到行情数据：%s（%s ~ %s）' % (code, start, end))

        df = _normalize_quotes(raw)

        if use_cache:
            os.makedirs(cache_dir, exist_ok=True)
            df.to_csv(cache_file, index=False)

    if df is None or df.empty:
        raise ValueError('行情数据为空：%s（%s ~ %s）' % (code, start, end))

    return df, code, real_market


def fetch_futures_daily(symbol):
    """获取期货日线，列同 fetch_daily。"""
    raw = ak_api.futures_daily(symbol)
    if raw is None or raw.empty:
        raise ValueError('未获取到期货行情数据：%s' % symbol)
    return _normalize_quotes(raw)


def fetch_futures_minute(symbol, period):
    """获取期货分钟线，period 取 '1' / '5' / '15' / '30' / '60'，列同 fetch_daily。"""
    raw = ak_api.futures_minute(symbol, period)
    if raw is None or raw.empty:
        raise ValueError('未获取到期货行情数据：%s（%s 分钟）' % (symbol, period))
    return _normalize_quotes(raw)
