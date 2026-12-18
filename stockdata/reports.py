"""财务报表与财务指标获取，A 股 / 港股统一入口。

数据来源：东方财富（通过 akshare）
- A 股报表：stock_<表>_sheet_by_report_em / stock_<表>_sheet_by_yearly_em
- 港股报表：stock_financial_hk_report_em（symbol 取 资产负债表/利润表/现金流量表）
"""

from . import ak_api
from .symbols import detect_market, to_em_symbol

SHEETS = ('资产负债表', '利润表', '现金流量表')

# 报表名 -> (按报告期接口名, 按年度接口名)
SHEET_FUNCS = {
    '资产负债表': ('stock_balance_sheet_by_report_em', 'stock_balance_sheet_by_yearly_em'),
    '利润表': ('stock_profit_sheet_by_report_em', 'stock_profit_sheet_by_yearly_em'),
    '现金流量表': ('stock_cash_flow_sheet_by_report_em', 'stock_cash_flow_sheet_by_yearly_em'),
}


def _resolve_market(code, market):
    """market 为 auto 时按代码位数推断市场。"""
    market = str(market or 'auto').upper()
    return detect_market(code) if market == 'AUTO' else market


def fetch_statement(code, sheet, freq='report', market='auto'):
    """获取单张完整财务报表，东方财富字段原样返回。

    参数：
        code    证券代码，A 股 6 位、港股 5 位
        sheet   报表名，取 SHEETS 之一
        freq    'report' 按报告期 / 'yearly' 按年度
        market  'auto' / 'A' / 'HK'
    """
    if sheet not in SHEET_FUNCS:
        raise ValueError('未知报表：%s' % sheet)
    if freq not in ('report', 'yearly'):
        raise ValueError('未知报表频率：%s' % freq)

    if _resolve_market(code, market) == 'A':
        func_name = SHEET_FUNCS[sheet][0 if freq == 'report' else 1]
        return ak_api.a_statement(to_em_symbol(code), func_name)

    indicator = '年度' if freq == 'yearly' else '报告期'
    return ak_api.hk_statement(stock=code, sheet=sheet, indicator=indicator)


def fetch_indicator(code, market='auto', annual=True, periods=4, start_year='2022'):
    """获取财务指标，返回最近 periods 期数据。

    参数：
        code        证券代码，A 股 6 位、港股 5 位
        market      'auto' / 'A' / 'HK'
        annual      是否只取年报（A 股按 12-31 过滤；港股接口按年度取数）
        periods     保留的期数
        start_year  A 股指标起始年份（港股接口无此参数）
    """
    if _resolve_market(code, market) == 'A':
        df = ak_api.a_indicator(code, start_year=start_year)
        df['日期'] = df['日期'].astype(str)
        if annual:
            df = df[df['日期'].str.contains('12-31', na=False)]
        return df.tail(periods).reset_index(drop=True)

    df = ak_api.hk_indicator(code, indicator='年度' if annual else '报告期')
    return df.head(periods).reset_index(drop=True)
