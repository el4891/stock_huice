"""akshare 唯一入口：集中导入与原始接口调用。

akshare 子模块多、导入慢，这里保持函数内延迟导入；业务层不要直接 import akshare。
"""

import pandas as pd

from .symbols import to_sina_symbol


def _ak():
    """延迟导入 akshare。"""
    import akshare as ak
    return ak


def _slice_dates(raw, start, end):
    """把新浪接口的 date 列统一为 datetime，并按起止日期截取。"""
    raw = raw.rename(columns={'date': 'datetime'})
    raw['datetime'] = pd.to_datetime(raw['datetime'])
    start_ts = pd.Timestamp(start)
    end_ts = pd.Timestamp(end)
    return raw[(raw['datetime'] >= start_ts) & (raw['datetime'] <= end_ts)].reset_index(drop=True)


def _primary_backup(message, primary, backup):
    """先走主接口，异常时回退备用接口；两者都失败则抛出统一错误。"""
    try:
        return primary()
    except Exception as primary_exc:
        try:
            raw = backup()
        except Exception as backup_exc:
            raise RuntimeError('%s：%s / %s' % (message, primary_exc, backup_exc)) from backup_exc
        if raw is None or raw.empty:
            raise primary_exc
        return raw


def daily_a(code, start, end, adjust):
    """A 股日线：优先东方财富接口，失败时回退新浪接口。"""

    def _em():
        return _ak().stock_zh_a_hist(symbol=code, period='daily', start_date=start,
                                     end_date=end, adjust=adjust)

    def _sina():
        raw = _ak().stock_zh_a_daily(symbol=to_sina_symbol(code), start_date=start,
                                     end_date=end, adjust=adjust)
        return _slice_dates(raw, start, end)

    return _primary_backup('东方财富接口与新浪接口均获取失败', _em, _sina)


def daily_hk(code, start, end, adjust):
    """港股日线：优先东方财富接口，失败时回退新浪接口（全历史数据需截取）。"""

    def _em():
        return _ak().stock_hk_hist(symbol=code, period='daily', start_date=start,
                                   end_date=end, adjust=adjust)

    def _sina():
        raw = _ak().stock_hk_daily(symbol=code, adjust=adjust)
        return _slice_dates(raw, start, end)

    return _primary_backup('东方财富接口与新浪接口均获取失败', _em, _sina)


def a_statement(symbol, func_name):
    """A 股报表：按接口名动态调用东方财富财务报表接口。"""
    return getattr(_ak(), func_name)(symbol=symbol)


def hk_statement(stock, sheet, indicator):
    """港股报表：资产负债表 / 利润表 / 现金流量表。"""
    return _ak().stock_financial_hk_report_em(stock=stock, symbol=sheet, indicator=indicator)


def a_indicator(symbol, start_year):
    """A 股财务指标。"""
    return _ak().stock_financial_analysis_indicator(symbol=symbol, start_year=start_year)


def hk_indicator(symbol, indicator='年度'):
    """港股财务指标。"""
    return _ak().stock_financial_hk_analysis_indicator_em(symbol=symbol, indicator=indicator)


def futures_minute(symbol, period):
    """期货分钟线（新浪）。"""
    return _ak().futures_zh_minute_sina(symbol=symbol, period=period)


def futures_daily(symbol):
    """期货日线（新浪）。"""
    return _ak().futures_zh_daily_sina(symbol=symbol)


def a_code_name():
    """A 股代码与名称列表（交易所代码表，稳定且无需实时行情）。"""
    return _ak().stock_info_a_code_name()


def a_spot():
    """A 股实时行情列表（东方财富，含代码、名称）。"""
    return _ak().stock_zh_a_spot_em()


def hk_spot():
    """港股实时行情列表（新浪，含代码、中文名称）。"""
    return _ak().stock_hk_spot()


def hk_spot_em():
    """港股实时行情列表（东方财富，含代码、名称）。"""
    return _ak().stock_hk_spot_em()


def a_individual_info(code):
    """A 股个股信息（含股票简称等）。"""
    return _ak().stock_individual_info_em(symbol=code)
