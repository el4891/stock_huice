"""下载完整财务报表（资产负债表 / 利润表 / 现金流量表）。

数据来源：东方财富（通过 akshare），统一走 stockdata 包的报表接口
- A 股：stock_<表>_sheet_by_report_em / stock_<表>_sheet_by_yearly_em
- 港股：stock_financial_hk_report_em（symbol 取 资产负债表/利润表/现金流量表）

用法：
    python xiazai_baobiao.py                        # 读取本目录 config.ini，输出到 ./output
    python xiazai_baobiao.py -f codes.ini -o out    # 指定股票清单与输出目录
    python xiazai_baobiao.py --freq yearly --force  # 只下载年度数据并覆盖已存在文件
"""
import argparse
import os
import sys
import time
from pathlib import Path

import pandas as pd

# 源码运行时把仓库根目录加入 sys.path，便于导入共享的 stockdata 包；打包后该包已随 exe 收集
if not getattr(sys, 'frozen', False):
    _ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if _ROOT not in sys.path:
        sys.path.insert(0, _ROOT)

from field_names import rename_columns  # pyright: ignore[reportImplicitRelativeImport]
from stockdata.reports import SHEETS, fetch_statement


def read_codes(path):
    """读取股票代码清单，返回有效代码行列表；跳过空行与 # 注释（含行尾注释）。"""
    codes = []
    # utf-8-sig 兼容带 BOM 的 UTF-8 文件
    with open(path, 'r', encoding='utf-8-sig') as file:
        for raw in file:
            # 统一按 # 截断整行/行尾注释，再去除首尾空白（含 CRLF 的 \r）
            line = raw.split('#', 1)[0].strip()
            if line:
                codes.append(line)
    return codes


def main():
    parser = argparse.ArgumentParser(description='下载完整财务报表')
    parser.add_argument('-f', '--file', help='股票代码清单文件，默认本目录 config.ini')
    parser.add_argument('-o', '--outdir', help='输出目录，默认本目录 output')
    parser.add_argument('--freq', choices=('report', 'yearly', 'both'), default='both',
                        help='report=按报告期, yearly=按年度, both=两者都下（默认）')
    parser.add_argument('--force', action='store_true', help='已存在的文件也重新下载')
    parser.add_argument('--sleep', type=float, default=1.0, help='每次请求间隔秒数，默认 1.0')
    args = parser.parse_args()

    base = Path(__file__).resolve().parent
    config = Path(args.file).resolve() if args.file else base / 'config.ini'
    outdir = Path(args.outdir).resolve() if args.outdir else base / 'output'
    outdir.mkdir(parents=True, exist_ok=True)

    try:
        codes = read_codes(config)
    except FileNotFoundError:
        print(f'not flond file: {config}')
        return
    except Exception as e:
        print(f'read file error {e}')
        return

    freqs = ('report', 'yearly') if args.freq == 'both' else (args.freq,)
    ok, failed = 0, []

    for code in codes:
        # 非法代码只打印错误并跳过，不发起下载请求（与 baobiao_fenxi 规则一致：不超过 6 位数字）
        if not (code.isdigit() and len(code) <= 6):
            print(f'skip(非法代码): {code}（应为不超过 6 位的数字）')
            continue
        for sheet in SHEETS:
            for freq in freqs:
                target = outdir / f'{code}_{sheet}_{freq}.csv'
                if target.exists() and not args.force:
                    print(f'skip(已存在): {target.name}')
                    continue
                try:
                    df = fetch_statement(code, sheet, freq)
                except Exception as e:
                    print(f'fail: {code} {sheet} {freq} -> {e}')
                    failed.append(f'{code} {sheet} {freq}')
                    continue
                if not isinstance(df, pd.DataFrame) or df.empty:
                    print(f'empty: {code} {sheet} {freq}')
                    failed.append(f'{code} {sheet} {freq}')
                    continue
                # 保存前把东方财富的英文字段名换成中文表头
                df = rename_columns(df, sheet)
                df.to_csv(target, index=False, encoding='utf-8-sig')
                ok += 1
                print(f'saved: {target.name} ({len(df)} 行)')
                time.sleep(args.sleep)

    print('----------------------------------------------------------------------------------------')
    print(f'完成 {ok} 个文件，失败 {len(failed)} 个')
    for item in failed:
        print(f'  失败: {item}')
    print('-------end---------\n')


if __name__ == '__main__':
    sys.exit(main())
