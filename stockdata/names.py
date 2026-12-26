"""股票名称查询：按代码获取证券简称，带进程内缓存与失败降级。

数据来源：akshare 行情/代码表接口，统一放在 ak_api 中调用。
优先使用稳定的交易所代码表；任何联网或解析异常都返回空字符串，
保证离线时主流程照常运行。
"""

from . import ak_api
from .symbols import detect_market, normalize

# 进程内缓存：同一轮运行里每个代码只查一次
_NAME_CACHE = {}
_SPOT_CACHE = {}

# 行情/代码表中代码列、名称列的候选列名（不同接口命名不一致）
_CODE_COLS = ('代码', 'code', 'symbol', 'SECURITY_CODE')
_NAME_COLS = ('名称', 'name', '中文名称', 'SECURITY_NAME_ABBR', 'A股简称', '证券简称')


def _cols(df, candidates):
    """返回 df 中第一个匹配的候选列名，找不到返回 None。"""
    for col in candidates:
        if col in df.columns:
            return col
    return None


def _code_key(code, market):
    """规范化为代码键：A 股 6 位、港股 5 位，便于与行情表匹配。"""
    norm, _ = normalize(code, market=market)
    return norm


def _to_mapping(raw, market):
    """从行情/代码表 DataFrame 构建 代码 -> 名称 映射。"""
    code_col = _cols(raw, _CODE_COLS)
    name_col = _cols(raw, _NAME_COLS)
    if code_col is None or name_col is None:
        return {}
    mapping = {}
    width = 6 if market == 'A' else 5
    for code, name in zip(raw[code_col].astype(str), raw[name_col].astype(str)):
        digits = ''.join(ch for ch in code if ch.isdigit())
        if not digits:
            continue
        clean = str(name).strip()
        if clean and clean != 'nan':
            mapping[digits.zfill(width)] = clean
    return mapping


def _try_sources(market, loaders):
    """依次尝试多个数据源，返回首个非空映射；全部失败返回空字典。"""
    for load in loaders:
        try:
            mapping = _to_mapping(load(), market)
            if mapping:
                return mapping
        except Exception:
            continue
    return {}


def _load_spot(market):
    """按市场拉取一次行情/代码表，构建 代码 -> 名称 映射。"""
    if market == 'A':
        # 交易所代码表最稳定；东方财富行情作为备用
        return _try_sources(market, (ak_api.a_code_name, ak_api.a_spot))
    # 港股：新浪行情优先；东方财富行情作为备用
    return _try_sources(market, (ak_api.hk_spot, ak_api.hk_spot_em))


def _from_individual_info(code):
    """A 股兜底：从个股信息接口的 item/value 行中取「股票简称」。"""
    raw = ak_api.a_individual_info(code)
    item_col = _cols(raw, ('item', '项目'))
    value_col = _cols(raw, ('value', '值'))
    if item_col is None or value_col is None:
        return ''
    for item, value in zip(raw[item_col].astype(str), raw[value_col].astype(str)):
        if item.strip() == '股票简称':
            clean = str(value).strip()
            return '' if clean == 'nan' else clean
    return ''


def name_from_df(df):
    """从已有指标 DataFrame 中直接提取名称（如港股 SECURITY_NAME_ABBR），无需联网。"""
    if df.empty:
        return ''
    for col in ('股票名称',) + _NAME_COLS:
        if col not in df.columns:
            continue
        for value in df[col]:
            if isinstance(value, str) and value.strip() and value.strip() != 'nan':
                return value.strip()
    return ''


def fetch_name(code, market='auto'):
    """按证券代码查询股票简称；失败返回空字符串，不影响主流程。"""
    try:
        market = detect_market(code) if str(market).upper() in ('AUTO', '自动', '') else str(market).upper()
        key = _code_key(code, market)
    except ValueError:
        return ''
    if key in _NAME_CACHE:
        return _NAME_CACHE[key]
    name = ''
    try:
        if market not in _SPOT_CACHE:
            _SPOT_CACHE[market] = _load_spot(market)
        name = _SPOT_CACHE[market].get(key, '')
    except Exception:
        name = ''
    if not name and market == 'A':
        try:
            name = _from_individual_info(key)
        except Exception:
            name = ''
    if name:
        _NAME_CACHE[key] = name
    return name
