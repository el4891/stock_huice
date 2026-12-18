"""Heuristic style self-check for embedded C/C++ sources.

Usage:
    python check_embedded_style.py <file-or-dir> [<file-or-dir> ...]
"""

import re
import sys
from pathlib import Path

SOURCE_SUFFIXES = {".c", ".h", ".cpp", ".hpp", ".cc"}
HEADER_FIELDS = ("@file", "@brief", "@author", "@date", "@copyright")
HEADER_SCAN_LINES = 15
MAX_FUNCTION_LINES = 100
SKIP_WORDS = {"if", "for", "while", "switch", "do", "else", "return", "sizeof", "catch"}

FUNC_START = re.compile(r"^[A-Za-z_][A-Za-z0-9_\s\*]*?\b([A-Za-z_][A-Za-z0-9_]*)\s*\([^;]*\)\s*$")
RAW_REG = re.compile(r"\*\s*\(\s*(?:volatile\s+)?(?:u?int(?:8|16|32|64)_t|unsigned\s+\w+|unsigned)\s*\*\s*\)")


def strip_noise(line):
    line = re.sub(r"/\*.*?\*/", "", line)
    line = re.sub(r"//.*$", "", line)
    line = re.sub(r'"(\\.|[^"\\])*"', '""', line)
    line = re.sub(r"'(\\.|[^'\\])*'", "''", line)
    return line


def iter_sources(targets):
    for target in targets:
        path = Path(target)
        if path.is_dir():
            for item in sorted(path.rglob("*")):
                if item.is_file() and item.suffix.lower() in SOURCE_SUFFIXES:
                    yield item
        elif path.is_file() and path.suffix.lower() in SOURCE_SUFFIXES:
            yield path


def read_text(path):
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return None


def check_encoding(path, text):
    findings = []
    if text.startswith("\ufeff"):
        findings.append((path, 1, "WARN", "UTF-8 BOM found, save as UTF-8 without BOM"))
    if "\r\n" in text:
        findings.append((path, 1, "WARN", "CRLF line endings found, convert to LF"))
    return findings


def check_header(path, lines):
    head = "\n".join(lines[:HEADER_SCAN_LINES])
    missing = [field for field in HEADER_FIELDS if field not in head]
    if missing:
        return [(path, 1, "ERROR", "missing file header field(s): " + ", ".join(missing))]
    return []


def check_log_macro(path, lines):
    findings = []
    for number, line in enumerate(lines, start=1):
        if "UTILS_ALOGI" in line:
            findings.append((path, number, "ERROR", "UTILS_ALOGI is not allowed, use UTILS_ALOGD"))
    return findings


def check_raw_register(path, lines):
    findings = []
    for number, line in enumerate(lines, start=1):
        if RAW_REG.search(strip_noise(line)):
            findings.append((path, number, "ERROR", "raw volatile register access, use HAL/MMIO helper"))
    return findings


def find_block_end(lines, start):
    depth = 0
    for index in range(start, len(lines)):
        for char in strip_noise(lines[index]):
            if char == "{":
                depth += 1
            elif char == "}":
                depth -= 1
                if depth == 0:
                    return index
    return len(lines) - 1


def match_function_start(line):
    if line[:1] in (" ", "\t", "#", "/", "*", "}"):
        return None
    match = FUNC_START.match(line)
    if match is None or match.group(1) in SKIP_WORDS:
        return None
    return match.group(1)


def iter_function_defs(lines):
    index = 0
    while index < len(lines):
        name = match_function_start(lines[index].rstrip("\n"))
        brace = index + 1
        while name and brace < len(lines) and not lines[brace].strip():
            brace += 1
        if not name or brace >= len(lines) or lines[brace].strip() != "{":
            index += 1
            continue
        yield index, name, brace
        index = find_block_end(lines, brace) + 1


def check_function_length(path, lines):
    findings = []
    for index, name, brace in iter_function_defs(lines):
        length = find_block_end(lines, brace) - index + 1
        if length > MAX_FUNCTION_LINES:
            findings.append((path, index + 1, "ERROR",
                             "function '%s' has %d lines, limit is %d" % (name, length, MAX_FUNCTION_LINES)))
    return findings


def comment_block_start(lines, index):
    cursor = index - 1
    while cursor >= 0 and not lines[cursor].strip():
        cursor -= 1
    if cursor < 0:
        return None
    if lines[cursor].strip().endswith("*/"):
        while cursor >= 0 and "/*" not in lines[cursor]:
            cursor -= 1
        return cursor if cursor >= 0 else None
    if lines[cursor].strip().startswith("//"):
        while cursor >= 0 and lines[cursor].strip().startswith("//"):
            cursor -= 1
        return cursor + 1
    return None


def check_comment_scope(path, lines):
    findings = []
    for index, _name, _brace in iter_function_defs(lines):
        if not lines[index].startswith("static"):
            continue
        start = comment_block_start(lines, index)
        if start is not None:
            findings.append((path, start + 1, "WARN",
                             "comment on non-public function, comment only public functions called from 3+ places"))
    return findings


def check_file(path):
    text = read_text(path)
    if text is None:
        return [(path, 1, "WARN", "not valid UTF-8, skipped")]
    lines = text.splitlines()
    findings = []
    findings.extend(check_encoding(path, text))
    findings.extend(check_header(path, lines))
    findings.extend(check_log_macro(path, lines))
    findings.extend(check_raw_register(path, lines))
    findings.extend(check_function_length(path, lines))
    findings.extend(check_comment_scope(path, lines))
    return findings


def main(argv):
    if len(argv) < 2:
        print("usage: python check_embedded_style.py <file-or-dir> [...]")
        return 2
    findings = []
    checked = 0
    for path in iter_sources(argv[1:]):
        checked += 1
        findings.extend(check_file(path))
    for path, number, level, message in findings:
        print("%s:%d: [%s] %s" % (path, number, level, message))
    errors = sum(1 for item in findings if item[2] == "ERROR")
    print("checked %d file(s), %d finding(s), %d error(s)" % (checked, len(findings), errors))
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
