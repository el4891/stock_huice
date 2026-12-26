import argparse
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

# 源码运行时把仓库根目录加入 sys.path，便于导入共享的 stockdata 包；打包后该包已随 exe 收集
if not getattr(sys, 'frozen', False):
    _ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if _ROOT not in sys.path:
        sys.path.insert(0, _ROOT)

from stockdata import fetch_indicator, fetch_name, name_from_df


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


def shujudayin(df):
    print('----------------------------------------------------------------------------------------')
    print(df.iloc[:, 4:11])
    if '资产负债率(%)' in df.columns:
        print(f'资产负债率 {df['资产负债率(%)'].iloc[-1]}')
    elif 'DEBT_ASSET_RATIO' in df.columns:
        print(f'资产负债率 {df['DEBT_ASSET_RATIO'].iloc[-1]}')

    if '每股经营性现金流(元)' in df.columns:
        print(f'每股经营性现金流(元) {df['每股经营性现金流(元)'].iloc[-1]}')
    elif 'PER_NETCASH_OPERATE' in df.columns:
        print(f'每股经营性现金流(元) {df['PER_NETCASH_OPERATE'].iloc[-1]}')

    if '扣除非经常性损益后的每股收益(元)' in df.columns:
        print(f'扣除非经常性损益后的每股收益(元) {df['扣除非经常性损益后的每股收益(元)'].iloc[-1]}')
    elif 'DILUTED_EPS' in df.columns:
        print(f'扣除非经常性损益后的每股收益(元) {df['DILUTED_EPS'].iloc[-1]}')

    if '三项费用比重' in df.columns:
        print(f'三项费用比重 {df['三项费用比重'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'三项费用比重 {df['DILUTED_EPS'].iloc[-1]}')

    if '净资产收益率(%)' in df.columns:
        print(f'净资产收益率(%) {df['净资产收益率(%)'].iloc[-1]}')
    elif 'ROE_AVG' in df.columns:
        print(f'净资产收益率(%) {df['ROE_AVG'].iloc[-1]}')

    if '销售毛利率(%)' in df.columns:
        print(f'销售毛利率(%) {df['销售毛利率(%)'].iloc[-1]}')
    elif 'ROE_AVG' in df.columns:
        print(f'销售毛利率(%) {df['GROSS_PROFIT_RATIO'].iloc[-1]}')

    if '应收账款周转率(次)' in df.columns:
        print(f'应收账款周转率(次) {df['应收账款周转率(次)'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'应收账款周转率(次) {df['DILUTED_EPS'].iloc[-1]}')

    if '存货周转率(次)' in df.columns:
        print(f'存货周转率(次) {df['存货周转率(次)'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'存货周转率(次) {df['DILUTED_EPS'].iloc[-1]}')

    if '速动比率' in df.columns:
        print(f'速动比率 {df['速动比率'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'速动比率 {df['DILUTED_EPS'].iloc[-1]}')

    if '流动比率' in df.columns:
        print(f'流动比率 {df['流动比率'].iloc[-1]}')
    elif 'CURRENT_RATIO' in df.columns:
        print(f'流动比率 {df['CURRENT_RATIO'].iloc[-1]}')

    if '现金比率(%)' in df.columns:
        print(f'现金比率(%) {df['现金比率(%)'].iloc[-1]}')
    # elif 'DILUTED_EPS' in df.columns:
    #     print(f'现金比率(%) {df['DILUTED_EPS'].iloc[-1]}')

    # 与股票代码合并输出名称；取不到名称时只输出代码
    name = name_from_df(df)
    print(f'{symbol_tmp} {name}'.rstrip())


if __name__ == '__main__':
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
        with open(path, 'r', encoding='utf-8') as file:
            for line in file:
                symbol_tmp = line.rstrip('\n')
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
                shujudayin(df)
    except FileNotFoundError:
        print('not flond file')
    except Exception as e:
        print(f'read file error{e}')
    print('-------end---------\n')
