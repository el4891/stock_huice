"""统一打包入口：用 PyInstaller 把各子项目打成 Windows 可执行文件。

用法（在任意目录执行均可，项目路径由本文件位置推导）：
    python build.py                     # 列出可打包项目
    python build.py yw_celue            # 打包指定项目（默认单文件）
    python build.py yw_celue --onedir   # 打包成目录形式（启动更快，便于排查问题）
    python build.py yw_celue --console  # 保留控制台窗口，便于查看异常输出
    python build.py yw_celue -n my_app  # 自定义 exe 名称
    python build.py yw_celue --dry-run  # 只打印命令与复制计划，不实际打包
    python build.py all                 # 依次打包全部项目，首个失败即中止

说明：
    - 本脚本只使用标准库；PyInstaller 是构建期依赖，缺失时会提示并自动安装。
    - 各项目参数集中在 build_specs.py，本文件只负责通用流程。
    - 产物仍落在各项目的 dist 目录；运行期需要读写的文件复制到 exe 同目录。
"""

import argparse
import copy
import importlib.util
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from build_specs import PROJECTS


def _has_module(name):
    """判断当前解释器是否可导入指定模块（不真正 import，避免拖慢启动）。"""
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ValueError):
        return False


def _default_pip_hint(spec):
    """按声明的依赖生成安装命令，项目可用 pip_hint 覆盖。"""
    deps = list(spec.runtime_deps)
    if spec.qt_bindings and spec.qt_bindings[0] not in deps:
        deps.append(spec.qt_bindings[0])
    return 'pip install ' + ' '.join(deps)


def _check_runtime_deps(spec):
    """检查运行期依赖，返回实际使用的 Qt 绑定名；缺库直接报错退出。"""
    missing = [name for name in spec.runtime_deps if not _has_module(name)]
    qt_used = None
    if spec.qt_bindings:
        qt_used = next((name for name in spec.qt_bindings if _has_module(name)), None)
        if qt_used is None:
            missing.append(' 或 '.join(spec.qt_bindings))
    if missing:
        print('[错误] %s 缺少运行期依赖：%s' % (spec.key, '、'.join(missing)))
        print('       请先执行： %s' % (spec.pip_hint or _default_pip_hint(spec)))
        raise SystemExit(1)
    if qt_used:
        print('[信息] %s Qt 绑定：%s' % (spec.key, qt_used))
    return qt_used


def _ensure_pyinstaller(spec, auto_install):
    """确保 PyInstaller 可用；auto_install 为 True 时用 pip 自动安装。"""
    if _has_module('PyInstaller'):
        return
    if not auto_install:
        print('[错误] 未安装 PyInstaller，请执行： pip install pyinstaller')
        raise SystemExit(1)
    print('[信息] 未检测到 PyInstaller，正在安装 ...')
    result = subprocess.run(
        [sys.executable, '-m', 'pip', 'install', 'pyinstaller'],
        cwd=str(spec.project_dir),
    )
    if result.returncode != 0:
        print('[错误] PyInstaller 安装失败，请手动执行： pip install pyinstaller')
        raise SystemExit(result.returncode)


def _data_separator():
    """PyInstaller --add-data 的源/目标分隔符：Windows 用分号，其它平台用冒号。"""
    return ';' if sys.platform.startswith('win') else ':'


def _build_command(spec, args, qt_used, entry):
    """拼装 PyInstaller 命令行参数。"""
    sep = _data_separator()
    build_dir = spec.project_dir / 'build'
    cmd = [
        sys.executable, '-m', 'PyInstaller',
        '--noconfirm',
        '--clean',
        '--onefile' if not args.onedir else '--onedir',
        '--console' if args.console else '--windowed',
        '--name', args.name,
        '--distpath', str(spec.project_dir / 'dist'),
        '--workpath', str(build_dir),
        '--specpath', str(build_dir),
        '--paths', str(spec.project_dir),
    ]

    # 只读资源打入 exe 内部
    for source, target in spec.bundled:
        if source.exists():
            cmd += ['--add-data', '%s%s%s' % (source, sep, target)]
        else:
            print('[警告] 未找到资源：%s，已跳过' % source)

    # akshare 大量使用函数内延迟导入、backtrader 按字符串加载指标，必须整体收集
    for name in spec.collect_submodules:
        cmd += ['--collect-submodules', name]
    for name in spec.collect_data:
        cmd += ['--collect-data', name]
    for name in spec.hidden_imports:
        cmd += ['--hidden-import', name]
    for path in spec.extra_paths:
        cmd += ['--paths', str(path)]

    # 排除未使用的另一套 Qt 绑定，避免体积翻倍和插件冲突
    for binding in spec.qt_bindings:
        if binding != qt_used:
            cmd += ['--exclude-module', binding]

    if args.icon:
        icon_path = Path(args.icon).expanduser()
        if icon_path.exists():
            cmd += ['--icon', str(icon_path.resolve())]
        else:
            print('[警告] 未找到图标文件：%s，已跳过' % icon_path)

    cmd.append(str(entry))
    return cmd


def _exe_dir(spec, args):
    """返回 exe 实际输出目录：单文件在 dist 下，目录形式在 dist/<name> 下。"""
    dist_dir = spec.project_dir / 'dist'
    return dist_dir if not args.onedir else dist_dir / args.name


def _copy_runtime_files(spec, args):
    """把运行期需要读写的文件、目录放到 exe 同目录。"""
    target_dir = _exe_dir(spec, args)
    target_dir.mkdir(parents=True, exist_ok=True)
    for name in spec.copy_to_dist:
        source = spec.project_dir / name
        if not source.exists():
            print('[警告] 未找到 %s，已跳过复制' % source)
            continue
        target = target_dir / name
        # 已存在的同名文件/目录直接覆盖合并，保证多次打包结果一致
        if source.is_dir():
            shutil.copytree(source, target, dirs_exist_ok=True)
        else:
            shutil.copyfile(source, target)
    for name in spec.ensure_dirs:
        (target_dir / name).mkdir(parents=True, exist_ok=True)
    # 项目私有处理（如改写配置里的路径）由配置提供，公共流程不掺入具体项目逻辑
    if spec.post_copy is not None:
        spec.post_copy(target_dir)
    return target_dir


def _report(spec, args):
    """打印产物位置与体积，方便直接双击运行。"""
    exe_path = _exe_dir(spec, args) / ('%s.exe' % args.name)
    if not exe_path.exists():
        print('[错误] 未找到产物：%s' % exe_path)
        raise SystemExit(1)
    size_mb = exe_path.stat().st_size / 1024 / 1024
    print('')
    print('[完成] 可执行文件：%s（%.1f MB）' % (exe_path, size_mb))
    print('[完成] 发布目录：%s' % _exe_dir(spec, args))
    if spec.report_hint:
        print('       %s' % spec.report_hint)


def _dry_run(spec, args, qt_used):
    """打印将要执行的命令与复制计划，不实际打包。"""
    entry = spec.entry
    if spec.launcher_code:
        # 实际的临时入口在打包时才写入系统临时目录，这里只做占位展示
        entry = Path('<系统临时目录>') / 'pyi_entry.py'
    print('[预演] 打包命令：%s' % ' '.join(_build_command(spec, args, qt_used, entry)))
    print('[预演] 产物目录：%s' % _exe_dir(spec, args))
    for name in spec.copy_to_dist:
        source = spec.project_dir / name
        state = '存在' if source.exists() else '缺失，将跳过'
        print('[预演] 复制：%s -> %s（%s）' % (source, _exe_dir(spec, args) / name, state))
    for name in spec.ensure_dirs:
        print('[预演] 建目录：%s' % (_exe_dir(spec, args) / name))
    if spec.post_copy is not None:
        print('[预演] 后处理：%s' % spec.post_copy.__name__)


def build_project(spec, args):
    """按配置打包单个项目。"""
    scripts = [spec.entry]
    if spec.cli_script is not None:
        scripts.append(spec.cli_script)
    for script in scripts:
        if not script.exists():
            print('[错误] 未找到脚本：%s' % script)
            raise SystemExit(1)

    qt_used = _check_runtime_deps(spec)
    if args.dry_run:
        _dry_run(spec, args, qt_used)
        return

    _ensure_pyinstaller(spec, auto_install=not args.no_install)

    # 入口写在系统临时目录，避免 --clean 清理 build 目录时把它删掉
    with tempfile.TemporaryDirectory(prefix='build_%s_' % spec.key) as tmp_dir:
        entry = spec.entry
        if spec.launcher_code:
            entry = Path(tmp_dir) / 'pyi_entry.py'
            entry.write_text(spec.launcher_code, encoding='utf-8')
        cmd = _build_command(spec, args, qt_used, entry)
        print('[信息] 开始打包：%s' % ' '.join(cmd))
        result = subprocess.run(cmd, cwd=str(spec.project_dir))
    if result.returncode != 0:
        print('[错误] PyInstaller 打包失败，返回码：%s' % result.returncode)
        raise SystemExit(result.returncode)

    _copy_runtime_files(spec, args)
    _report(spec, args)


def _print_projects():
    """打印可用项目与用法。"""
    print('可用项目：')
    width = max(len(spec.key) for spec in PROJECTS.values())
    for spec in PROJECTS.values():
        print('  %-*s  %s（默认 exe 名：%s）' % (width, spec.key, spec.title, spec.name))
    print('')
    print('用法： python build.py <项目名> [--onedir] [--console] [-n 名称] [--icon 图标] [--dry-run]')
    print('       python build.py all  # 依次打包全部项目')


def main(argv=None):
    parser = argparse.ArgumentParser(description='统一打包入口（PyInstaller）')
    parser.add_argument('project', nargs='?', choices=sorted(PROJECTS) + ['all'],
                        help='项目名；留空列出全部项目；all 表示依次打包全部')
    parser.add_argument('-n', '--name', default='', help='exe 名称（默认取项目配置；all 模式不可用）')
    parser.add_argument('--onedir', action='store_true', help='打包成目录形式（默认为单文件）')
    parser.add_argument('--console', action='store_true', help='保留控制台窗口，便于排查异常')
    parser.add_argument('--icon', default='', help='exe 图标文件路径（.ico）')
    parser.add_argument('--no-install', action='store_true', help='不自动安装 PyInstaller')
    parser.add_argument('--dry-run', action='store_true', help='只打印命令与复制计划，不实际打包')
    args = parser.parse_args(argv)

    if not args.project:
        _print_projects()
        return

    if args.project == 'all':
        if args.name:
            print('[错误] all 模式不能指定 --name，请逐个项目打包')
            raise SystemExit(1)
        specs = list(PROJECTS.values())
    else:
        specs = [PROJECTS[args.project]]

    for index, spec in enumerate(specs, 1):
        if len(specs) > 1:
            print('')
            print('[信息] （%d/%d）%s' % (index, len(specs), spec.key))
        # 每轮用独立副本，避免 -n 的默认值在项目之间互相串用
        options = copy.copy(args)
        if not options.name:
            options.name = spec.name
        build_project(spec, options)

    if len(specs) > 1:
        print('')
        print('[完成] 已处理 %d 个项目' % len(specs))


if __name__ == '__main__':
    main()
