"""各子项目的 PyInstaller 打包配置。

由根目录 build.py 读取，只在构建期使用，不参与 exe 运行。
新增项目时在 PROJECTS 中登记一条 BuildSpec 即可，build.py 无需改动。
"""

import configparser
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

# 仓库根目录：所有项目路径都由它推导，保证从任意工作目录执行结果一致
ROOT = Path(__file__).resolve().parent


@dataclass
class BuildSpec:
    """单个项目的打包参数。"""

    key: str                                              # 命令行项目名（与目录名一致）
    title: str                                            # 项目说明，用于 build.py 的项目列表
    project_dir: Path                                     # 项目目录，dist/build 也生成在这里
    name: str                                             # 默认 exe 名称
    entry: Path                                           # PyInstaller 入口脚本
    cli_script: Path | None = None                        # 需被子进程复用的脚本
    runtime_deps: tuple[str, ...] = ()                    # 运行期依赖，缺失直接报错
    qt_bindings: tuple[str, ...] = ()                     # 候选 Qt 绑定；为空表示不涉及 Qt
    pip_hint: str = ''                                    # 依赖缺失时的安装提示，留空按依赖自动生成
    bundled: tuple[tuple[Path, str], ...] = ()            # --add-data：(源路径, exe 内目标目录)
    collect_submodules: tuple[str, ...] = ()              # 需要整体收集子模块的第三方包
    collect_data: tuple[str, ...] = ()                    # 需要收集数据文件的第三方包
    hidden_imports: tuple[str, ...] = ()                  # 动态执行或间接导入的模块
    extra_paths: tuple[Path, ...] = ()                    # 额外 --paths（公共模块落地后使用）
    copy_to_dist: tuple[str, ...] = ()                    # 复制到 exe 同目录的文件/目录
    ensure_dirs: tuple[str, ...] = ()                     # 只在发布目录创建的空目录
    launcher_code: str = ''                               # 临时入口源码，留空则以 entry 作为入口
    post_copy: Callable[[Path], None] | None = None       # 复制完成后的项目私有处理
    report_hint: str = ''                                 # 打包完成后的发布提示


# 两个回测项目的发布提示相同
_BACKTEST_REPORT_HINT = '该目录可直接拷贝到其它 Windows 机器运行，无需安装 Python 和第三方库。'

# ---------------------------- 均线回归 ----------------------------
_JUNXIAN_DIR = ROOT / 'junxian_huigui'

JUNXIAN_SPEC = BuildSpec(
    key='junxian_huigui',
    title='三条均线自由组合条件回测（Qt 界面）',
    project_dir=_JUNXIAN_DIR,
    name='junxian_huigui',
    entry=_JUNXIAN_DIR / 'junxian_huigui_ui.py',
    runtime_deps=('pandas', 'backtrader', 'akshare'),
    qt_bindings=('PyQt5', 'PySide6'),
    pip_hint='pip install -r junxian_huigui/requirements.txt',
    bundled=(
        (_JUNXIAN_DIR / 'assets', 'assets'),
        (_JUNXIAN_DIR / 'settings.ini', '.'),
    ),
    collect_submodules=('akshare', 'backtrader'),
    collect_data=('akshare',),
    extra_paths=(ROOT,),
    copy_to_dist=('settings.ini', 'data_cache'),
    report_hint=_BACKTEST_REPORT_HINT,
)

# ---------------------------- 业务策略 ----------------------------
_YW_DIR = ROOT / 'yw_celue'

YW_SPEC = BuildSpec(
    key='yw_celue',
    title='一条均线 + 下跌买入 + 回落卖出回测（Qt 界面）',
    project_dir=_YW_DIR,
    name='yw_celue',
    entry=_YW_DIR / 'yw_celue_ui.py',
    runtime_deps=('pandas', 'backtrader', 'akshare'),
    qt_bindings=('PyQt5', 'PySide6'),
    pip_hint='pip install -r yw_celue/requirements.txt',
    bundled=(
        (_YW_DIR / 'assets', 'assets'),
        (_YW_DIR / 'settings.ini', '.'),
    ),
    collect_submodules=('akshare', 'backtrader'),
    collect_data=('akshare',),
    extra_paths=(ROOT,),
    copy_to_dist=('settings.ini', 'data_cache'),
    report_hint=_BACKTEST_REPORT_HINT,
)

# ---------------------------- 财报分析 ----------------------------
_BAOBIAO_DIR = ROOT / 'baobiao_fenxi'

# 临时入口代码：仅用于本次构建，不写入项目目录。
# 界面通过 QProcess 调用 baobiaofenxi.py，打包后 sys.executable 变成 exe 自身，
# 因此让同一个 exe 具备两种模式：正常启动界面；带 "-u 脚本" 启动时执行分析脚本。
_BAOBIAO_LAUNCHER = '''"""PyInstaller 临时入口：兼容界面以子进程方式调用分析脚本。"""
import io
import os
import runpy
import sys
from pathlib import Path

RUNTIME_DIR = Path(sys.executable).resolve().parent
CLI_SCRIPT = RUNTIME_DIR / 'baobiaofenxi.py'

# 界面用 sys.executable（即本 exe）启动分析脚本，参数为 -u 脚本 -f 配置 -o 输出
is_worker = len(sys.argv) > 2 and sys.argv[1] == '-u' and sys.argv[2].endswith('.py')

if is_worker:
    # windowed 模式下 PyInstaller 会把标准输出置为空写入器，需重新绑定到 QProcess 的管道
    for fd, name in ((1, 'stdout'), (2, 'stderr')):
        try:
            stream = io.TextIOWrapper(
                os.fdopen(os.dup(fd), 'wb', buffering=0),
                encoding='utf-8', errors='replace', line_buffering=True,
            )
            setattr(sys, name, stream)
        except OSError:
            pass
    sys.argv = [str(CLI_SCRIPT)] + sys.argv[3:]
    runpy.run_path(str(CLI_SCRIPT), run_name='__main__')
    sys.stdout.flush()
    sys.stderr.flush()
else:
    import baobiao_ui

    # 界面按 __file__ 定位资源，打包后统一改到 exe 同目录（配置与输出需要可写）
    baobiao_ui.SCRIPT_DIR = RUNTIME_DIR
    baobiao_ui.SCRIPT_PATH = CLI_SCRIPT
    baobiao_ui.DEFAULT_CONFIG = RUNTIME_DIR / 'config.ini'
    baobiao_ui.DEFAULT_OUTPUT = RUNTIME_DIR / 'output'
    baobiao_ui.SETTINGS_PATH = RUNTIME_DIR / 'setting.ini'
    baobiao_ui.main()
'''


def _rewrite_baobiao_settings(target_dir: Path):
    """复制界面设置，并把配置/输出路径改到发布目录，避免 exe 写回源码目录。"""
    source = _BAOBIAO_DIR / 'setting.ini'
    if not source.exists():
        print('[警告] 未找到 %s，界面使用默认设置' % source)
        return
    parser = configparser.ConfigParser(interpolation=None)
    try:
        parser.read(source, encoding='utf-8')
    except (OSError, configparser.Error) as exc:
        print('[警告] 读取 %s 失败（%s），界面使用默认设置' % (source, exc))
        return
    if parser.has_section('ui'):
        parser.set('ui', 'config', str(target_dir / 'config.ini'))
        parser.set('ui', 'output', str(target_dir / 'output'))
    try:
        with open(target_dir / 'setting.ini', 'w', encoding='utf-8') as file:
            parser.write(file)
    except OSError as exc:
        print('[警告] 写入 setting.ini 失败（%s），界面使用默认设置' % exc)


BAOBIAO_SPEC = BuildSpec(
    key='baobiao_fenxi',
    title='A 股 / 港股财务指标抓取与汇总（Qt 界面 + 命令行）',
    project_dir=_BAOBIAO_DIR,
    name='baobiao_fenxi',
    entry=_BAOBIAO_DIR / 'baobiao_ui.py',
    cli_script=_BAOBIAO_DIR / 'baobiaofenxi.py',
    runtime_deps=('akshare', 'numpy', 'pandas'),
    qt_bindings=('PyQt5', 'PySide6'),
    pip_hint='pip install akshare numpy pandas PyQt5',
    hidden_imports=('baobiaofenxi',),
    collect_submodules=('akshare',),
    collect_data=('akshare',),
    extra_paths=(ROOT,),
    copy_to_dist=('baobiaofenxi.py', 'config.ini'),
    ensure_dirs=('output',),
    launcher_code=_BAOBIAO_LAUNCHER,
    post_copy=_rewrite_baobiao_settings,
    report_hint='请整目录拷贝（含 baobiaofenxi.py、config.ini、setting.ini、output）。',
)

# ---------------------------- 抽奖工具 ----------------------------
_CHOUJIANG_DIR = ROOT / 'tools' / 'choujiang'

# 临时入口代码：把配置路径改到 exe 同目录，避免写入打包临时目录
_CHOUJIANG_LAUNCHER = '''"""PyInstaller 临时入口：把配置路径改到 exe 同目录。"""
import sys
from pathlib import Path

RUNTIME_DIR = Path(sys.executable).resolve().parent

# 先引入配置模块并改写路径，后续模块共用同一个模块对象，读写都落在 exe 同目录
import config_store
config_store.CONFIG_PATH = RUNTIME_DIR / 'settings.json'

import main
main.main()
'''

CHOUJIANG_SPEC = BuildSpec(
    key='choujiang',
    title='抽奖转盘（PySide6 界面）',
    project_dir=_CHOUJIANG_DIR,
    name='choujiang',
    entry=_CHOUJIANG_DIR / 'main.py',
    runtime_deps=('PySide6',),
    qt_bindings=('PySide6',),
    pip_hint='pip install "PySide6>=6.8,<7"',
    copy_to_dist=('settings.json',),
    launcher_code=_CHOUJIANG_LAUNCHER,
    report_hint='请整目录拷贝（含 settings.json），否则首次运行会生成默认配置。',
)

# ---------------------------- 图片转 PDF ----------------------------
_IMG_TO_PDF_DIR = ROOT / 'tools' / 'img_to_pdf'

IMG_TO_PDF_SPEC = BuildSpec(
    key='img_to_pdf',
    title='图片按顺序合成 PDF（PySide6 界面）',
    project_dir=_IMG_TO_PDF_DIR,
    name='img_to_pdf',
    entry=_IMG_TO_PDF_DIR / 'main.py',
    runtime_deps=('PySide6', 'PIL'),
    qt_bindings=('PySide6',),
    pip_hint='pip install -r tools/img_to_pdf/requirements.txt',
    report_hint='单文件 exe，离线运行；截图、照片等生成的 PDF 均不联网。',
)

# 注册顺序即 python build.py all 的执行顺序
PROJECTS = {
    JUNXIAN_SPEC.key: JUNXIAN_SPEC,
    YW_SPEC.key: YW_SPEC,
    BAOBIAO_SPEC.key: BAOBIAO_SPEC,
    CHOUJIANG_SPEC.key: CHOUJIANG_SPEC,
    IMG_TO_PDF_SPEC.key: IMG_TO_PDF_SPEC,
}
