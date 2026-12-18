"""图片合成 PDF 的主窗口。"""
from __future__ import annotations

from pathlib import Path

from PySide6.QtCore import QThread, QTimer, Qt, QUrl, Signal
from PySide6.QtGui import QDesktopServices
from PySide6.QtWidgets import (
    QAbstractItemView,
    QCheckBox,
    QComboBox,
    QFileDialog,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QProgressBar,
    QPushButton,
    QSpinBox,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

import pdf_builder

# 下拉框选项：(值, 显示文本)
SORT_CHOICES = (
    ('natural', '文件名自然排序（p2 排在 p10 前）'),
    ('name', '文件名排序'),
    ('mtime', '修改时间排序'),
)
PAGE_CHOICES = (
    ('a4', 'A4（210 × 297 mm）'),
    ('letter', 'Letter（8.5 × 11 in）'),
    ('auto', '按图片原尺寸'),
)
FIT_CHOICES = (
    ('contain', '等比缩放，四周留白'),
    ('cover', '裁剪填满整页'),
)
ORIENTATION_CHOICES = (
    ('auto', '自动（宽图用横向页）'),
    ('portrait', '纵向'),
    ('landscape', '横向'),
)

# 预览表格最多展示的行数，避免超大目录卡住界面
PREVIEW_LIMIT = 2000


def _fill_combo(combo: QComboBox, choices: tuple[tuple[str, str], ...]) -> None:
    """按 (值, 文本) 列表填充下拉框。"""
    for value, text in choices:
        combo.addItem(text, value)


class BuildWorker(QThread):
    """在后台线程生成 PDF，避免阻塞界面。"""

    progress = Signal(int, int, str)
    succeeded = Signal(object)
    failed = Signal(str)

    def __init__(
        self,
        files: list[Path],
        output: Path,
        layout: pdf_builder.LayoutOptions,
        all_frames: bool,
    ) -> None:
        super().__init__()
        self._files = files
        self._output = output
        self._layout = layout
        self._all_frames = all_frames
        self._cancelled = False

    def request_cancel(self) -> None:
        """请求中断生成，下一张图片处理前生效。"""
        self._cancelled = True

    def run(self) -> None:
        """执行生成并把结果通过信号发回界面。"""
        try:
            result = pdf_builder.build_pdf(
                self._files,
                self._output,
                self._layout,
                self._all_frames,
                progress=self.progress.emit,
                should_cancel=lambda: self._cancelled,
            )
        except pdf_builder.BuildCancelled:
            self.failed.emit('已取消生成')
        except Exception as error:  # noqa: BLE001 - 界面需要展示所有失败原因
            self.failed.emit(str(error) or error.__class__.__name__)
        else:
            self.succeeded.emit(result)


class MainWindow(QMainWindow):
    """选择目录、确认顺序并生成 PDF 的主窗口。"""

    def __init__(self) -> None:
        super().__init__()
        self._worker: BuildWorker | None = None
        self._auto_output: str = ''          # 自动推导的输出路径，切换目录时据此判断是否可覆盖
        self._files: list[Path] = []         # 当前生成顺序；扫描后可由用户手动调整
        self.setWindowTitle('图片转 PDF')
        self.resize(960, 700)
        self._init_ui()
        self._refresh_preview()

    def _init_ui(self) -> None:
        """搭建界面并连接信号。"""
        central = QWidget()
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.addWidget(self._build_source_group())
        root.addWidget(self._build_layout_group())
        root.addWidget(self._build_preview_group(), 1)
        root.addLayout(self._build_action_row())

        self._preview_timer = QTimer(self)
        self._preview_timer.setSingleShot(True)
        self._preview_timer.setInterval(300)
        self._preview_timer.timeout.connect(self._refresh_preview)

    def _build_source_group(self) -> QGroupBox:
        """输入目录与输出文件区域。"""
        group = QGroupBox('输入与输出')
        grid = QGridLayout(group)

        self.input_edit = QLineEdit()
        self.input_edit.setPlaceholderText('请选择存放图片的目录')
        self.browse_input_button = QPushButton('浏览...')
        self.recursive_check = QCheckBox('包含子目录')

        self.output_edit = QLineEdit()
        self.output_edit.setPlaceholderText('默认为所选文件夹名.pdf')
        self.browse_output_button = QPushButton('浏览...')

        grid.addWidget(QLabel('图片目录'), 0, 0)
        grid.addWidget(self.input_edit, 0, 1)
        grid.addWidget(self.browse_input_button, 0, 2)
        grid.addWidget(self.recursive_check, 0, 3)
        grid.addWidget(QLabel('输出 PDF'), 1, 0)
        grid.addWidget(self.output_edit, 1, 1)
        grid.addWidget(self.browse_output_button, 1, 2)
        grid.setColumnStretch(1, 1)

        self.browse_input_button.clicked.connect(self._browse_input)
        self.browse_output_button.clicked.connect(self._browse_output)
        self.input_edit.textChanged.connect(self._on_input_changed)
        self.recursive_check.toggled.connect(self._schedule_preview)
        return group

    def _build_layout_group(self) -> QGroupBox:
        """排序与页面排版参数区域。"""
        group = QGroupBox('排序与页面排版')
        grid = QGridLayout(group)

        self.sort_combo = QComboBox()
        _fill_combo(self.sort_combo, SORT_CHOICES)

        self.page_combo = QComboBox()
        _fill_combo(self.page_combo, PAGE_CHOICES)

        self.fit_combo = QComboBox()
        _fill_combo(self.fit_combo, FIT_CHOICES)

        self.orientation_combo = QComboBox()
        _fill_combo(self.orientation_combo, ORIENTATION_CHOICES)

        self.margin_spin = QSpinBox()
        self.margin_spin.setRange(0, 72)
        self.margin_spin.setValue(0)
        self.margin_spin.setSuffix(' pt')
        self.margin_spin.setToolTip('A4 / Letter 页面的四周留白，原尺寸模式忽略此值')

        self.frames_check = QCheckBox('多帧图片逐帧输出')
        self.frames_check.setToolTip('GIF / TIFF 等多帧文件勾选后每一帧占一页')

        grid.addWidget(QLabel('排序方式'), 0, 0)
        grid.addWidget(self.sort_combo, 0, 1)
        grid.addWidget(QLabel('页面尺寸'), 0, 2)
        grid.addWidget(self.page_combo, 0, 3)
        grid.addWidget(QLabel('缩放方式'), 1, 0)
        grid.addWidget(self.fit_combo, 1, 1)
        grid.addWidget(QLabel('页面方向'), 1, 2)
        grid.addWidget(self.orientation_combo, 1, 3)
        grid.addWidget(QLabel('页边留白'), 2, 0)
        grid.addWidget(self.margin_spin, 2, 1)
        grid.addWidget(self.frames_check, 2, 2, 1, 2)
        grid.setColumnStretch(1, 1)
        grid.setColumnStretch(3, 1)

        self.sort_combo.currentIndexChanged.connect(self._refresh_preview)
        return group

    def _build_preview_group(self) -> QGroupBox:
        """生成前的顺序预览表格与手动调序按钮。"""
        group = QGroupBox('顺序预览（可手动调整，生成以表格顺序为准）')
        layout = QVBoxLayout(group)

        tools = QHBoxLayout()
        self.move_top_button = QPushButton('上移到顶部')
        self.move_up_button = QPushButton('上移')
        self.move_down_button = QPushButton('下移')
        self.move_bottom_button = QPushButton('下移到底部')
        self.remove_button = QPushButton('移出列表')
        self.remove_button.setToolTip('从本次生成的 PDF 中移除，不删除硬盘上的原文件')
        for button in (
            self.move_top_button,
            self.move_up_button,
            self.move_down_button,
            self.move_bottom_button,
            self.remove_button,
        ):
            button.setEnabled(False)
            tools.addWidget(button)
        tools.addStretch(1)
        hint = QLabel('选中一行后操作；「刷新顺序」或切换排序方式会重置手动调整')
        hint.setStyleSheet('color: #666666;')
        tools.addWidget(hint)
        layout.addLayout(tools)

        self.preview_table = QTableWidget(0, 3)
        self.preview_table.setHorizontalHeaderLabels(['序号', '文件名', '大小'])
        self.preview_table.verticalHeader().setVisible(False)
        self.preview_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.preview_table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows
        )
        self.preview_table.setSelectionMode(
            QAbstractItemView.SelectionMode.SingleSelection
        )
        header = self.preview_table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.ResizeToContents)
        header.setSectionResizeMode(1, QHeaderView.ResizeMode.Stretch)
        header.setSectionResizeMode(2, QHeaderView.ResizeMode.ResizeToContents)
        layout.addWidget(self.preview_table)

        self.move_top_button.clicked.connect(lambda: self._apply_move('top'))
        self.move_up_button.clicked.connect(lambda: self._apply_move('up'))
        self.move_down_button.clicked.connect(lambda: self._apply_move('down'))
        self.move_bottom_button.clicked.connect(lambda: self._apply_move('bottom'))
        self.remove_button.clicked.connect(self._remove_selected)
        self.preview_table.itemSelectionChanged.connect(self._update_order_buttons)
        return group

    def _build_action_row(self) -> QHBoxLayout:
        """底部状态、进度与操作按钮。"""
        row = QHBoxLayout()
        self.status_label = QLabel('请选择图片目录')
        self.progress = QProgressBar()
        self.progress.setRange(0, 100)
        self.progress.setValue(0)
        self.progress.setFixedWidth(220)

        self.refresh_button = QPushButton('刷新顺序')
        self.refresh_button.setToolTip('按当前排序方式重新扫描目录，会重置手动调整的顺序')
        self.build_button = QPushButton('生成 PDF')
        self.build_button.setMinimumHeight(36)
        self.build_button.setStyleSheet('QPushButton { font-weight: bold; }')
        self.cancel_button = QPushButton('取消')
        self.cancel_button.hide()
        self.open_dir_button = QPushButton('打开输出目录')
        self.open_dir_button.setEnabled(False)

        row.addWidget(self.status_label, 1)
        row.addWidget(self.progress)
        row.addWidget(self.refresh_button)
        row.addWidget(self.build_button)
        row.addWidget(self.cancel_button)
        row.addWidget(self.open_dir_button)

        self.refresh_button.clicked.connect(self._refresh_preview)
        self.build_button.clicked.connect(self._start_build)
        self.cancel_button.clicked.connect(self._cancel_build)
        self.open_dir_button.clicked.connect(self._open_output_dir)
        return row

    # ------------------------------ 路径与预览 ------------------------------

    def _input_dir(self) -> Path | None:
        """返回输入目录，未填写或不存在时返回 None。"""
        text = self.input_edit.text().strip()
        if not text:
            return None
        path = Path(text)
        return path if path.is_dir() else None

    def _output_path(self) -> Path | None:
        """返回输出 PDF 路径，自动补 .pdf 后缀。"""
        text = self.output_edit.text().strip()
        if not text:
            return None
        path = Path(text)
        if path.suffix.lower() != '.pdf':
            path = path.with_suffix('.pdf') if path.suffix else path.with_name(path.name + '.pdf')
        return path

    def _sort_mode(self) -> str:
        """当前选择的排序方式。"""
        return str(self.sort_combo.currentData() or 'natural')

    def _layout_options(self) -> pdf_builder.LayoutOptions:
        """按界面选择构造排版参数。"""
        return pdf_builder.LayoutOptions(
            page_size=str(self.page_combo.currentData() or 'a4'),
            fit=str(self.fit_combo.currentData() or 'contain'),
            margin=int(self.margin_spin.value()),
            orientation=str(self.orientation_combo.currentData() or 'auto'),
        )

    def _current_files(self) -> list[Path]:
        """返回当前生成顺序（含手动调整结果）。"""
        return list(self._files)

    def _scan_files(self) -> list[Path]:
        """按当前目录与排序方式扫描图片，得到初始顺序。"""
        directory = self._input_dir()
        if directory is None:
            return []
        files = pdf_builder.collect_images(
            [directory], self.recursive_check.isChecked(), self._output_path()
        )
        return pdf_builder.sort_images(files, self._sort_mode())

    def _browse_input(self) -> None:
        """选择图片目录。"""
        start = str(self._input_dir() or Path.home())
        directory = QFileDialog.getExistingDirectory(self, '选择图片目录', start)
        if directory:
            self.input_edit.setText(directory)
            self._refresh_preview()

    def _browse_output(self) -> None:
        """选择输出 PDF 路径。"""
        current = self._output_path()
        start = str(current) if current is not None else ''
        filename, _ = QFileDialog.getSaveFileName(
            self, '保存为 PDF', start, 'PDF 文件 (*.pdf)'
        )
        if filename:
            path = Path(filename)
            if path.suffix.lower() != '.pdf':
                path = path.with_name(path.name + '.pdf')
            self.output_edit.setText(str(path))

    def _on_input_changed(self) -> None:
        """输入目录变化后按文件夹名补全默认输出路径并刷新预览。"""
        directory = self._input_dir()
        if directory is not None:
            current = self.output_edit.text().strip()
            # 输出框为空或仍是自动推导的值时，跟随当前文件夹名更新；手动改过则不覆盖
            if not current or current == self._auto_output:
                folder_name = directory.name or '图片合集'
                self._auto_output = str(directory / f'{folder_name}.pdf')
                self.output_edit.setText(self._auto_output)
        # 目录变化时先清空旧列表，防止防抖期间误用上一个目录的顺序
        self._files = []
        self._render_preview()
        self._schedule_preview()

    def _schedule_preview(self) -> None:
        """延迟刷新预览，避免连续输入时反复扫描目录。"""
        self._preview_timer.start()

    def _refresh_preview(self) -> None:
        """重新扫描目录、重置为排序后的顺序并刷新表格。"""
        if self._worker is not None and self._worker.isRunning():
            return
        self._files = self._scan_files()
        self._render_preview()

    def _render_preview(self, select_row: int | None = None) -> None:
        """按当前生成顺序重绘预览表格，select_row 指定操作后要选中的行。"""
        files = self._files
        shown = files[:PREVIEW_LIMIT]
        self.preview_table.setRowCount(0)
        self.preview_table.setRowCount(len(shown))
        for row, path in enumerate(shown):
            try:
                size_text = f'{path.stat().st_size / 1024:.0f} KB'
            except OSError:
                size_text = '-'
            index_item = QTableWidgetItem(str(row + 1))
            index_item.setTextAlignment(Qt.AlignmentFlag.AlignCenter)
            name_item = QTableWidgetItem(path.name)
            name_item.setToolTip(str(path))
            self.preview_table.setItem(row, 0, index_item)
            self.preview_table.setItem(row, 1, name_item)
            self.preview_table.setItem(row, 2, QTableWidgetItem(size_text))

        if not files:
            if self._input_dir() is not None:
                message = '当前列表为空，可点击「刷新顺序」重新扫描目录'
            else:
                message = '请选择图片目录'
        elif len(files) > PREVIEW_LIMIT:
            message = f'共 {len(files)} 张图片（预览仅显示前 {PREVIEW_LIMIT} 张）'
        else:
            message = f'共 {len(files)} 张图片'
        self.status_label.setText(message)

        if select_row is not None and shown:
            target = max(0, min(select_row, len(shown) - 1))
            self.preview_table.selectRow(target)
            target_item = self.preview_table.item(target, 0)
            if target_item is not None:
                self.preview_table.scrollToItem(target_item)
        self._update_order_buttons()
        busy = self._worker is not None and self._worker.isRunning()
        self.build_button.setEnabled(not busy and bool(files))

    # ------------------------------ 手动调序 ------------------------------

    def _selected_row(self) -> int:
        """返回选中行号，未选中返回 -1。"""
        rows = self.preview_table.selectionModel().selectedRows()
        if rows:
            return rows[0].row()
        return self.preview_table.currentRow()

    def _update_order_buttons(self, busy: bool | None = None) -> None:
        """按选中行位置与运行状态更新调序/移出按钮的可用性。"""
        if busy is None:
            busy = self._worker is not None and self._worker.isRunning()
        row = self._selected_row()
        total = len(self._files)
        # 只能操作预览表格里显示出来的行
        visible = min(total, PREVIEW_LIMIT)
        valid = not busy and 0 <= row < visible
        self.move_top_button.setEnabled(valid and row > 0)
        self.move_up_button.setEnabled(valid and row > 0)
        self.move_down_button.setEnabled(valid and row < total - 1)
        self.move_bottom_button.setEnabled(valid and row < total - 1)
        self.remove_button.setEnabled(valid)

    def _apply_move(self, action: str) -> None:
        """把选中图片置顶/上移/下移/置底，只调整生成顺序，不改动原文件。"""
        row = self._selected_row()
        last = len(self._files) - 1
        if row < 0 or row > last:
            return
        if action == 'top':
            target = 0
        elif action == 'bottom':
            target = last
        elif action == 'up':
            target = row - 1
        elif action == 'down':
            target = row + 1
        else:
            return
        if target < 0 or target > last or target == row:
            return
        item = self._files.pop(row)
        self._files.insert(target, item)
        self._render_preview(select_row=target)

    def _remove_selected(self) -> None:
        """把选中图片从本次生成列表中移除，不删除硬盘上的原文件。"""
        row = self._selected_row()
        if row < 0 or row >= len(self._files):
            return
        removed = self._files.pop(row)
        next_row = min(row, len(self._files) - 1)
        self._render_preview(select_row=next_row if next_row >= 0 else None)
        if self._files:
            self.status_label.setText(
                f'已移出 {removed.name}，列表剩余 {len(self._files)} 张'
            )

    # ------------------------------ 生成流程 ------------------------------

    def _start_build(self) -> None:
        """校验参数后启动后台生成线程。"""
        if self._worker is not None and self._worker.isRunning():
            return
        if not self._files:
            # 输入路径刚变化、防抖尚未触发时先同步扫描一次
            self._refresh_preview()
        files = self._current_files()
        output = self._output_path()
        if not files:
            QMessageBox.warning(self, '提示', '请先选择包含图片的目录')
            return
        if output is None:
            QMessageBox.warning(self, '提示', '请设置输出 PDF 路径')
            return
        if output.exists():
            answer = QMessageBox.question(
                self,
                '确认覆盖',
                f'{output.name} 已存在，是否覆盖？',
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            )
            if answer != QMessageBox.StandardButton.Yes:
                return

        estimate = pdf_builder.estimate_memory_bytes(len(files), self._layout_options())
        if estimate > pdf_builder.MEMORY_WARN_BYTES:
            answer = QMessageBox.question(
                self,
                '提示',
                f'共 {len(files)} 张图片，预计占用约 {estimate / 1024 ** 3:.1f} GB 内存，'
                '建议分成多个目录生成。是否继续？',
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            )
            if answer != QMessageBox.StandardButton.Yes:
                return

        self._worker = BuildWorker(files, output, self._layout_options(), self.frames_check.isChecked())
        self._worker.progress.connect(self._on_progress)
        self._worker.succeeded.connect(self._on_succeeded)
        self._worker.failed.connect(self._on_failed)
        self._set_running(True)
        self.status_label.setText('正在生成...')
        self._worker.start()

    def _cancel_build(self) -> None:
        """请求取消当前生成。"""
        if self._worker is not None:
            self._worker.request_cancel()
            self.cancel_button.setEnabled(False)
            self.status_label.setText('正在取消...')

    def _on_progress(self, current: int, total: int, message: str) -> None:
        """更新进度条与状态文字。"""
        self.progress.setRange(0, max(1, total))
        self.progress.setValue(current)
        self.status_label.setText(message)

    def _on_succeeded(self, result: pdf_builder.BuildResult) -> None:
        """生成成功：展示统计信息并允许打开目录。"""
        self._set_running(False)
        size_mb = result.bytes_written / 1024 / 1024
        self.status_label.setText(
            f'已生成 {result.page_count} 页 PDF：{result.output}（{size_mb:.2f} MB）'
        )
        self.open_dir_button.setEnabled(True)
        lines = [f'页数：{result.page_count}', f'文件：{result.output}']
        lines.extend(result.warnings[:10])
        if len(result.warnings) > 10:
            lines.append(f'另有 {len(result.warnings) - 10} 条警告未显示')
        QMessageBox.information(self, '生成完成', '\n'.join(lines))

    def _on_failed(self, message: str) -> None:
        """生成失败或取消：恢复按钮并提示原因。"""
        self._set_running(False)
        self.status_label.setText(message)
        if message != '已取消生成':
            QMessageBox.critical(self, '生成失败', message)

    def _set_running(self, running: bool) -> None:
        """切换生成中/空闲状态下的控件可用性。"""
        for widget in (
            self.input_edit,
            self.browse_input_button,
            self.recursive_check,
            self.output_edit,
            self.browse_output_button,
            self.sort_combo,
            self.page_combo,
            self.fit_combo,
            self.orientation_combo,
            self.margin_spin,
            self.frames_check,
            self.refresh_button,
            self.preview_table,
        ):
            widget.setEnabled(not running)
        self._update_order_buttons(busy=running)
        self.build_button.setEnabled(not running and bool(self._files))
        self.cancel_button.setVisible(running)
        self.cancel_button.setEnabled(running)
        if not running:
            self.progress.setValue(0)

    def _open_output_dir(self) -> None:
        """在文件管理器中打开输出目录。"""
        output = self._output_path()
        if output is None:
            return
        QDesktopServices.openUrl(QUrl.fromLocalFile(str(output.parent)))

    def closeEvent(self, event) -> None:
        """关闭窗口时中断仍在运行的生成任务，未结束则暂不关闭。"""
        if self._worker is not None and self._worker.isRunning():
            self._worker.request_cancel()
            if not self._worker.wait(5000):
                QMessageBox.information(self, '提示', '仍在处理当前图片，请稍后再关闭')
                event.ignore()
                return
        event.accept()
