"""图片按顺序合成 PDF 的核心逻辑，不依赖 Qt，界面与脚本共用。"""
from __future__ import annotations

import os
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from PIL import Image, ImageOps

# 支持的图片扩展名（小写）
SUPPORTED_EXTS = frozenset(
    {'.jpg', '.jpeg', '.png', '.bmp', '.gif', '.webp', '.tif', '.tiff'}
)

# 页面尺寸，单位 pt（1 pt = 1/72 英寸），与 Pillow 的 resolution 参数配合
PAGE_SIZES: dict[str, tuple[float, float]] = {
    'a4': (595.0, 842.0),
    'letter': (612.0, 792.0),
}

# 内存估算告警阈值：超过后提示分批生成
MEMORY_WARN_BYTES = 1_500 * 1024 * 1024


class BuildCancelled(Exception):
    """用户主动取消生成。"""


@dataclass(frozen=True)
class LayoutOptions:
    """页面排版参数。

    page_size 取 a4 / letter / auto；fit 取 contain（等比缩放）或 cover（裁剪填满）；
    margin 单位为 pt；orientation 取 auto / portrait / landscape。
    """

    page_size: str = 'a4'
    fit: str = 'contain'
    margin: int = 0
    dpi: int = 150
    orientation: str = 'auto'


@dataclass
class BuildResult:
    """生成结果的统计信息。"""

    output: Path
    page_count: int
    image_count: int
    bytes_written: int
    warnings: list[str] = field(default_factory=list)


def natural_key(name: str) -> tuple:
    """把文件名切成文本/数字片段，使 p2 排在 p10 之前。"""
    parts = re.split(r'(\d+)', name.casefold())
    key: list[tuple[int, object]] = []
    for part in parts:
        if not part:
            continue
        # 数字片段带上类型标记，避免文本与数字直接比较
        key.append((0, int(part)) if part.isdigit() else (1, part))
    return tuple(key) + ((2, name.casefold()),)


def collect_images(
    inputs: Sequence[Path],
    recursive: bool = False,
    exclude: Path | None = None,
) -> list[Path]:
    """收集支持的图片文件；目录按 recursive 决定是否展开子目录，结果按绝对路径去重。"""
    excluded = exclude.resolve() if exclude is not None else None
    found: dict[str, Path] = {}
    for item in inputs:
        path = Path(item).expanduser()
        if path.is_file():
            candidates = [path]
        elif path.is_dir():
            pattern = '**/*' if recursive else '*'
            try:
                candidates = sorted(path.glob(pattern))
            except OSError:
                continue
        else:
            continue
        for candidate in candidates:
            try:
                if not candidate.is_file():
                    continue
            except OSError:
                continue
            if candidate.suffix.lower() not in SUPPORTED_EXTS:
                continue
            resolved = candidate.resolve()
            if excluded is not None and resolved == excluded:
                continue
            found.setdefault(str(resolved), resolved)
    return list(found.values())


def sort_images(files: Sequence[Path], mode: str = 'natural') -> list[Path]:
    """按指定方式排序：natural（默认）/ name / mtime。"""
    items = list(files)
    if mode == 'mtime':

        def key(path: Path) -> tuple:
            try:
                stamp = path.stat().st_mtime
            except OSError:
                stamp = 0.0
            return (stamp, natural_key(path.name), str(path).casefold())

        return sorted(items, key=key)
    if mode == 'name':
        return sorted(items, key=lambda path: (path.name.casefold(), natural_key(path.name)))
    return sorted(items, key=lambda path: (natural_key(path.name), str(path).casefold()))


def estimate_memory_bytes(image_count: int, layout: LayoutOptions) -> int:
    """按单页画布大小粗略估算峰值内存，供界面提前提示。

    原尺寸模式下页面等于图片像素，按常见手机照片 1200 万像素估算。
    """
    if layout.page_size == 'auto':
        width, height = 4000, 3000
    else:
        width, height = _target_pixels((1000, 1000), layout)
    return max(0, int(image_count)) * width * height * 3


def _target_pixels(size: tuple[int, int], layout: LayoutOptions) -> tuple[int, int]:
    """计算完成后每页画布的像素尺寸。"""
    base = PAGE_SIZES.get(layout.page_size)
    if base is None:
        # auto：页面尺寸等于图片像素，配合 72 dpi 让像素 1:1 对应 pt
        return max(1, size[0]), max(1, size[1])
    width_pt, height_pt = base
    landscape = layout.orientation == 'landscape' or (
        layout.orientation == 'auto' and size[0] > size[1]
    )
    if landscape:
        width_pt, height_pt = height_pt, width_pt
    scale = max(1, int(layout.dpi)) / 72.0
    return max(1, round(width_pt * scale)), max(1, round(height_pt * scale))


def _to_rgb(image: Image.Image) -> Image.Image:
    """统一转成 PDF 能接受的 RGB；透明区域合成白底，16 位灰度按比例降到 8 位。"""
    if image.mode in ('I', 'I;16', 'I;16B', 'I;16L', 'I;16N', 'F'):
        image = image.convert('I').point(lambda value: value * (255.0 / 65535.0)).convert('L')
    if image.mode in ('RGBA', 'LA', 'PA', 'P', 'RGBa') or 'transparency' in image.info:
        rgba = image.convert('RGBA')
        canvas = Image.new('RGB', rgba.size, (255, 255, 255))
        canvas.paste(rgba, mask=rgba.getchannel('A'))
        return canvas
    if image.mode != 'RGB':
        return image.convert('RGB')
    return image


def render_page(image: Image.Image, layout: LayoutOptions) -> Image.Image:
    """按排版参数把单张图片渲染成整页 RGB 画布。"""
    prepared = _to_rgb(ImageOps.exif_transpose(image))
    target = _target_pixels(prepared.size, layout)
    if layout.page_size == 'auto':
        return prepared
    scale = max(1, int(layout.dpi)) / 72.0
    margin = max(0, round(max(0, int(layout.margin)) * scale))
    inner = (
        max(1, target[0] - margin * 2),
        max(1, target[1] - margin * 2),
    )
    if layout.fit == 'cover':
        scaled = ImageOps.fit(prepared, inner, method=Image.Resampling.LANCZOS)
    else:
        scaled = ImageOps.pad(
            prepared, inner, method=Image.Resampling.LANCZOS, color=(255, 255, 255)
        )
    page = Image.new('RGB', target, (255, 255, 255))
    page.paste(scaled, (margin, margin))
    return page


def _open_frames(path: Path, all_frames: bool) -> list[Image.Image]:
    """读取图片内容；多帧格式默认只取第一帧，复制后立即关闭文件句柄。"""
    with Image.open(path) as image:
        count = getattr(image, 'n_frames', 1) if all_frames else 1
        frames: list[Image.Image] = []
        for index in range(max(1, count)):
            image.seek(index)
            frames.append(image.copy())
        return frames


def _count_pdf_pages(path: Path) -> int:
    """用极简结构统计 PDF 页数，避免为自检再引入 PDF 解析库。"""
    data = path.read_bytes()
    return len(re.findall(rb'/Type\s*/Page(?![s])', data))


def _write_pdf(pages: list[Image.Image], output: Path, layout: LayoutOptions) -> None:
    """先写临时文件并校验页数，确认无误后再替换目标文件。"""
    output.parent.mkdir(parents=True, exist_ok=True)
    resolution = 72.0 if layout.page_size == 'auto' else float(max(1, int(layout.dpi)))
    temp_path = output.with_name(output.name + '.tmp')
    try:
        pages[0].save(
            temp_path,
            format='PDF',
            save_all=True,
            append_images=pages[1:],
            resolution=resolution,
        )
        actual = _count_pdf_pages(temp_path)
        if actual != len(pages):
            raise ValueError(f'PDF 页数校验失败：期望 {len(pages)} 页，实际 {actual} 页')
        os.replace(temp_path, output)
    finally:
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass


def build_pdf(
    sources: Sequence[Path],
    output: Path,
    layout: LayoutOptions = LayoutOptions(),
    all_frames: bool = False,
    progress: Callable[[int, int, str], None] | None = None,
    should_cancel: Callable[[], bool] | None = None,
) -> BuildResult:
    """把图片按传入顺序写成一个 PDF，返回页数等统计。

    progress(已处理张数, 总张数, 说明) 用于界面反馈；should_cancel 返回 True 时抛
    BuildCancelled。单张图片读取失败只记警告，不中断整体生成。
    """
    files = list(sources)
    if not files:
        raise ValueError('没有可用的图片文件')

    total = len(files)
    warnings: list[str] = []
    pages: list[Image.Image] = []
    try:
        for index, path in enumerate(files, 1):
            if should_cancel is not None and should_cancel():
                raise BuildCancelled('已取消生成')
            if progress is not None:
                progress(index - 1, total, f'正在处理 {path.name}')
            try:
                frames = _open_frames(path, all_frames)
            except (OSError, ValueError, Image.DecompressionBombError) as error:
                warnings.append(f'跳过无法读取的文件：{path.name}（{error}）')
                if progress is not None:
                    progress(index, total, warnings[-1])
                continue
            for frame in frames:
                try:
                    pages.append(render_page(frame, layout))
                finally:
                    frame.close()
            if progress is not None:
                progress(index, total, f'已处理 {index}/{total}')

        if not pages:
            raise ValueError('所有图片都无法读取，未生成 PDF')

        _write_pdf(pages, output, layout)
    finally:
        for page in pages:
            page.close()

    return BuildResult(
        output=output,
        page_count=len(pages),
        image_count=total,
        bytes_written=output.stat().st_size if output.exists() else 0,
        warnings=warnings,
    )
