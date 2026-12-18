"""证券代码规范化：市场判定、统一代码、各接口所需前缀。"""

import re

# 东方财富报表接口的 A 股前缀规则：沪市 / 深市 / 北交所
_EM_PREFIXES = (
    (('60', '68', '9'), 'SH'),
    (('00', '30', '20'), 'SZ'),
    (('4', '8'), 'BJ'),
)


def _digits(symbol):
    """去掉非数字字符，返回纯数字代码。"""
    code = re.sub(r'\D', '', str(symbol or ''))
    if not code:
        raise ValueError('证券代码不能为空')
    return code


def detect_market(symbol):
    """按代码位数推断市场：6 位及以上为 A 股，5 位及以下为港股。"""
    return 'A' if len(_digits(symbol)) >= 6 else 'HK'


def normalize(symbol, market='auto'):
    """规范化证券代码，返回 (代码, 市场)。

    A 股为 6 位数字，港股为 5 位数字（不足补零）。
    """
    code = _digits(symbol)
    market = str(market or 'auto').upper()
    if market in ('AUTO', '自动'):
        market = detect_market(code)

    if market == 'A':
        if len(code) > 6:
            raise ValueError('A 股代码应为 6 位数字，例如 600519')
        return code.zfill(6), 'A'

    if market == 'HK':
        if len(code) > 5:
            raise ValueError('港股代码应为 5 位数字，例如 00700')
        return code.zfill(5), 'HK'

    raise ValueError('未知市场：%s' % market)


def market_name(market):
    """市场代码转中文名称。"""
    return 'A股' if market == 'A' else '港股'


def to_em_symbol(code):
    """A 股代码转东方财富报表接口需要的带市场前缀代码，如 SH600519。"""
    code = _digits(code)
    for prefixes, prefix in _EM_PREFIXES:
        if code.startswith(prefixes):
            return prefix + code
    raise ValueError('无法识别的 A 股代码: %s' % code)


def to_sina_symbol(code):
    """A 股代码转新浪日线接口需要的交易所前缀：6 开头沪市，0/3 深市，4/8 北交所。"""
    code = _digits(code)
    if code.startswith('6'):
        return 'sh' + code
    if code.startswith(('0', '3')):
        return 'sz' + code
    if code.startswith(('4', '8')):
        return 'bj' + code
    return 'sh' + code
