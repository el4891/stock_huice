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

from stockdata import fetch_indicator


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

    print(symbol_tmp)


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
                if not csv_path.exists():
                    stock_code_len = len(symbol_tmp)
                    if stock_code_len == 6:
                        df = fetch_indicator(symbol_tmp, market='A')
                    elif stock_code_len < 6:
                        df = fetch_indicator(symbol_tmp, market='HK')
                    else:
                        raise ValueError('证券代码长度不正确：%s' % symbol_tmp)

                    numeric_cols = df.select_dtypes(include=[np.number]).columns
                    averages = df[numeric_cols].mean()
                    # mean() 在 pandas 类型存根中可能被推断为标量，实际返回 Series
                    df = pd.concat([df, averages.to_frame().T.rename(index={0: 'average'})], ignore_index=True)  # pyright: ignore[reportAttributeAccessIssue]
                    df.to_csv(csv_path, index=False, encoding='utf-8-sig')
                else:
                    df = pd.read_csv(csv_path)
                shujudayin(df)
    except FileNotFoundError:
        print('not flond file')
    except Exception as e:
        print(f'read file error{e}')
    print('-------end---------\n')
