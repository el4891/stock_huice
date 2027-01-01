import argparse
import configparser
import io
import os
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

try:
    import colorama
except ImportError:
    colorama = None  # 未安装时降级为纯文本输出

# 源码运行时把仓库根目录加入 sys.path，便于导入共享的 stockdata 包；打包后该包已随 exe 收集
if not getattr(sys, 'frozen', False):
    _ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if _ROOT not in sys.path:
        sys.path.insert(0, _ROOT)

from stockdata import fetch_indicator, fetch_name, name_from_df

# 以下规则常量需与 baobiao_ui.py 保持一致（指标名须与日志输出前缀一致）
RULE_ITEMS = (
    '资产负债率',
    '三项费用比重',
    '净资产收益率(%)',
    '应收账款周转率(次)',
    '存货周转率(次)',
    '速动比率',
    '流动比率',
    '现金比率(%)',
)
# 每股现金流质量校验：每股经营性现金流 低于扣非每股收益的 90% 时标红
CASHFLOW_ITEM = '每股经营性现金流(元)'
EPS_ITEM = '扣除非经常性损益后的每股收益(元)'
CASHFLOW_EPS_RATIO = 0.9
# 日志中“指标名 数值”的数值部分，缺少数值（如 nan）时匹配不到
VALUE_RE = r'(-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)'
# 阈值规则与界面共用同一份配置，路径与 baobiao_ui.py 的 SETTINGS_PATH 一致
SETTINGS_PATH = Path(__file__).resolve().parent / 'setting.ini'


def resolve_name(df, code, market):
    """确保 df 含「股票名称」列；返回 (名称, 是否需要回写 CSV)。"""
    # 优先复用 df 内嵌名称（如已有「股票名称」列或港股 SECURITY_NAME_ABBR），避免重复联网
    name = name_from_df(df)
    if not name:
        name = fetch_name(code, market=market)
    # 追加在最后一列，避免影响 df.iloc[:, 4:11] 与界面的列定位
    if name and name_from_df(df) == name and '股票名称' in df.columns:
        return name, False
    if not name and '股票名称' in df.columns:
        return '', False
    df['股票名称'] = name
    return name, True


def load_rules(path=None):
    """读取 setting.ini 的 [thresholds] 段，返回 [(行首正则, 'gt'/'lt', 阈值)]。"""
    settings = SETTINGS_PATH if path is None else Path(path)
    parser = configparser.ConfigParser(interpolation=None)
    try:
        if not settings.is_file():
            return []
        parser.read(settings, encoding='utf-8')
    except (OSError, configparser.Error):
        return []
    if not parser.has_section('thresholds'):
        return []
    rules = []
    for name in RULE_ITEMS:
        parts = [p.strip() for p in parser['thresholds'].get(name, '').split(',')]
        if len(parts) != 3:
            continue
        try:
            threshold = float(parts[2])
        except ValueError:
            continue
        if parts[0] not in ('1', 'on', 'true'):
            continue
        mode = 'lt' if parts[1] == 'lt' else 'gt'
        pattern = re.compile(rf'^{re.escape(name)}\s*{VALUE_RE}')
        rules.append((pattern, mode, threshold))
    return rules


def metric_value(line, name):
    """从“指标名 数值”格式的输出行中解析数值，取不到时返回 None。"""
    match = re.match(rf'^{re.escape(name)}\s*{VALUE_RE}', line)
    if not match:
        return None
    try:
        return float(match.group(1))
    except ValueError:
        return None


def line_color(line, rules):
    """按阈值规则返回该行颜色：'red' / 'green' / None。"""
    text = line.rstrip('\r')
    for pattern, mode, threshold in rules:
        match = pattern.match(text)
        if not match:
            continue
        try:
            number = float(match.group(1))
        except ValueError:
            return None
        hit = number > threshold if mode == 'gt' else number < threshold
        return 'red' if hit else 'green'
    return None


def colorize_lines(lines, rules):
    """对单只股票的输出行应用阈值、现金流与表格规则，返回每行颜色列表。"""
    colors = [line_color(line, rules) for line in lines]
    # 固定规则：扣非每股收益为负标红；每股经营性现金流低于其 90% 标红，否则标绿
    for index, line in enumerate(lines):
        eps = metric_value(line, EPS_ITEM)
        if eps is None:
            continue
        if eps < 0:
            colors[index] = 'red'
        # 向上回看最近一条每股经营性现金流（遇分隔线停止）
        for prev in range(index, -1, -1):
            text = lines[prev]
            if text.startswith(CASHFLOW_ITEM):
                cash = metric_value(text, CASHFLOW_ITEM)
                if cash is not None:
                    colors[prev] = 'red' if cash < eps * CASHFLOW_EPS_RATIO else 'green'
                break
            if text and not text.strip('-'):
                break
    # 固定规则：数据表格中扣非每股收益列为负时整表（含表头）标红
    expect_header = False
    table_span = None
    table_rows = []
    table_red = False
    for index, line in enumerate(lines):
        text = line.rstrip('\r')
        if text and not text.strip('-'):
            expect_header = True
            table_span = None
            table_rows = []
            table_red = False
            continue
        if expect_header:
            expect_header = False
            start = text.find(EPS_ITEM)
            if start >= 0:
                table_span = (start, start + len(EPS_ITEM))
                table_rows = [index]
            continue
        if table_span is None:
            continue
        head = text[:3]
        if not (text[:1].isdigit() or head.startswith(('average', '...'))):
            table_span = None
            table_rows = []
            table_red = False
            continue
        if table_red:
            colors[index] = 'red'
            continue
        table_rows.append(index)
        start, end = table_span
        try:
            number = float(text[start:end])
        except ValueError:
            continue
        if number < 0:
            table_red = True
            for row in table_rows:
                colors[row] = 'red'
            table_rows = []
    return colors


def format_line(line, color):
    """按颜色包装一行文本；未命中或 colorama 不可用时返回原文本。"""
    if color is None or colorama is None:
        return line
    code = colorama.Fore.RED if color == 'red' else colorama.Fore.GREEN
    return f'{code}{line}{colorama.Style.RESET_ALL}'


def shujudayin(df, rules=None):
    """输出单只股票的数据表与关键指标；命令行终端下按规则着色。"""
    if rules is None:
        rules = load_rules()
    lines = ['----------------------------------------------------------------------------------------']
    # 表格先捕获为文本行，便于判断是否整表标红
    buf = io.StringIO()
    print(df.iloc[:, 4:11], file=buf)
    lines.extend(buf.getvalue().splitlines())
    if '资产负债率(%)' in df.columns:
        lines.append(f'资产负债率 {df['资产负债率(%)'].iloc[-1]}')
    elif 'DEBT_ASSET_RATIO' in df.columns:
        lines.append(f'资产负债率 {df['DEBT_ASSET_RATIO'].iloc[-1]}')

    if '每股经营性现金流(元)' in df.columns:
        lines.append(f'每股经营性现金流(元) {df['每股经营性现金流(元)'].iloc[-1]}')
    elif 'PER_NETCASH_OPERATE' in df.columns:
        lines.append(f'每股经营性现金流(元) {df['PER_NETCASH_OPERATE'].iloc[-1]}')

    if '扣除非经常性损益后的每股收益(元)' in df.columns:
        lines.append(f'扣除非经常性损益后的每股收益(元) {df['扣除非经常性损益后的每股收益(元)'].iloc[-1]}')
    elif 'DILUTED_EPS' in df.columns:
        lines.append(f'扣除非经常性损益后的每股收益(元) {df['DILUTED_EPS'].iloc[-1]}')

    if '三项费用比重' in df.columns:
        lines.append(f'三项费用比重 {df['三项费用比重'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'三项费用比重 {df['DILUTED_EPS'].iloc[-1]}')

    if '净资产收益率(%)' in df.columns:
        lines.append(f'净资产收益率(%) {df['净资产收益率(%)'].iloc[-1]}')
    elif 'ROE_AVG' in df.columns:
        lines.append(f'净资产收益率(%) {df['ROE_AVG'].iloc[-1]}')

    if '销售毛利率(%)' in df.columns:
        lines.append(f'销售毛利率(%) {df['销售毛利率(%)'].iloc[-1]}')
    elif 'ROE_AVG' in df.columns:
        lines.append(f'销售毛利率(%) {df['GROSS_PROFIT_RATIO'].iloc[-1]}')

    if '应收账款周转率(次)' in df.columns:
        lines.append(f'应收账款周转率(次) {df['应收账款周转率(次)'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'应收账款周转率(次) {df['DILUTED_EPS'].iloc[-1]}')

    if '存货周转率(次)' in df.columns:
        lines.append(f'存货周转率(次) {df['存货周转率(次)'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'存货周转率(次) {df['DILUTED_EPS'].iloc[-1]}')

    if '速动比率' in df.columns:
        lines.append(f'速动比率 {df['速动比率'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'速动比率 {df['DILUTED_EPS'].iloc[-1]}')

    if '流动比率' in df.columns:
        lines.append(f'流动比率 {df['流动比率'].iloc[-1]}')
    elif 'CURRENT_RATIO' in df.columns:
        lines.append(f'流动比率 {df['CURRENT_RATIO'].iloc[-1]}')

    if '现金比率(%)' in df.columns:
        lines.append(f'现金比率(%) {df['现金比率(%)'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'现金比率(%) {df['DILUTED_EPS'].iloc[-1]}')

    # 与股票代码合并输出名称；取不到名称时只输出代码
    name = name_from_df(df)
    lines.append(f'{symbol_tmp} {name}'.rstrip())
    for line, color in zip(lines, colorize_lines(lines, rules)):
        print(format_line(line, color))


def read_config_codes(path):
    """读取配置文件，返回有效股票代码列表；跳过空行与 # 注释（含行尾注释）。"""
    codes = []
    # utf-8-sig 兼容带 BOM 的 UTF-8 文件
    with open(path, 'r', encoding='utf-8-sig') as file:
        for raw in file:
            # 统一按 # 截断整行/行尾注释，再去除首尾空白（含 CRLF 的 \r）
            line = raw.split('#', 1)[0].strip()
            if line:
                codes.append(line)
    return codes


if __name__ == '__main__':
    if colorama is not None:
        colorama.init()  # 终端中着色；重定向或界面子进程捕获时自动去除颜色码

    parser = argparse.ArgumentParser(description='config file')
    parser.add_argument('-f', '--file', required=False, help='config file')
    parser.add_argument('-o', '--output', required=False, help='output dir')
    args = parser.parse_args()

    path = 'config.ini'
    if args.file != None:
        path = Path(args.file).resolve()

    # csv 统一保存到脚本所在目录下的 output 目录，可通过 -o 覆盖
    output_dir = Path(__file__).resolve().parent / 'output'
    if args.output != None:
        output_dir = Path(args.output).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    try:
        codes = read_config_codes(path)
    except FileNotFoundError:
        print('not flond file')
        codes = []
    except Exception as e:
        print(f'read file error{e}')
        codes = []
    else:
        if not codes:
            print('配置文件中没有有效股票代码')

    # 阈值规则与界面共用 setting.ini；读取失败时不影响固定规则与整体流程
    rules = load_rules()
    for symbol_tmp in codes:
        try:
            # 非法行只影响当前行：非数字或长度超过 6 位直接打印错误并跳过
            if not (symbol_tmp.isdigit() and len(symbol_tmp) <= 6):
                raise ValueError('证券代码不合法：%s（应为不超过 6 位的数字）' % symbol_tmp)
            csv_path = output_dir / f'{symbol_tmp}.csv'
            stock_code_len = len(symbol_tmp)
            if stock_code_len == 6:
                market = 'A'
            elif stock_code_len < 6:
                market = 'HK'
            else:
                raise ValueError('证券代码长度不正确：%s' % symbol_tmp)

            if not csv_path.exists():
                df = fetch_indicator(symbol_tmp, market=market)
                numeric_cols = df.select_dtypes(include=[np.number]).columns
                averages = df[numeric_cols].mean()
                # mean() 在 pandas 类型存根中可能被推断为标量，实际返回 Series
                df = pd.concat([df, averages.to_frame().T.rename(index={0: 'average'})], ignore_index=True)  # pyright: ignore[reportAttributeAccessIssue]
                need_write = True
            else:
                df = pd.read_csv(csv_path)
                need_write = False

            # 补充股票名称；CSV 缺名称列时回写，保证缓存文件也带名称
            _name, name_added = resolve_name(df, symbol_tmp, market)
            if need_write or name_added:
                df.to_csv(csv_path, index=False, encoding='utf-8-sig')
            shujudayin(df, rules)
        except Exception as e:
            print(f'{symbol_tmp} 处理失败：{e}')
    print('-------end---------\n')
