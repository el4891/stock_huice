"""图片转 PDF 工具入口。"""
from __future__ import annotations

import sys

from PySide6.QtWidgets import QApplication

from main_window import MainWindow


def main() -> None:
    """启动应用。"""
    app = QApplication(sys.argv)
    app.setApplicationName('图片转 PDF')
    window = MainWindow()
    window.show()
    sys.exit(app.exec())


if __name__ == '__main__':
    main()
