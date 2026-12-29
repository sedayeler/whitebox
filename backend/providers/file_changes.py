import ast
import re
from bisect import bisect_left
from dataclasses import dataclass

from backend.providers._records import record_object
from backend.providers.adapter import FileChangeSummary

_HUNK_HEADER = re.compile(r"@@ -(\d{1,10})(?:,(\d{1,10}))? \+(\d{1,10})(?:,(\d{1,10}))? @@(?: .*)?")
_NO_NEWLINE = r"\ No newline at end of file"
_SYMBOL_LIMIT = 1_000_000


def _lines(text: str) -> list[str]:
    lines = text.replace("\r\n", "\n").split("\n")
    return lines[:-1] if lines[-1] == "" else lines


@dataclass(frozen=True, slots=True)
class _Hunk:
    old_start: int
    old_count: int
    new_start: int
    new_count: int
    lines: tuple[str, ...]

    def valid(self) -> bool:
        return (
            self.old_start >= bool(self.old_count)
            and self.new_start >= bool(self.new_count)
            and all(line and line[0] in " +-" for line in self.lines)
            and sum(line[0] != "+" for line in self.lines) == self.old_count
            and sum(line[0] != "-" for line in self.lines) == self.new_count
        )


def _unified_hunks(diff: str) -> list[_Hunk] | None:
    hunks = []
    header = None
    body: list[str] = []
    for line in _lines(diff):
        match = _HUNK_HEADER.fullmatch(line)
        if match is not None:
            if header is not None:
                hunks.append(_Hunk(*header, tuple(body)))
            old_start, old_count, new_start, new_count = match.groups()
            header = (int(old_start), int(old_count or "1"), int(new_start), int(new_count or "1"))
            body = []
        elif header is None:
            if not line.startswith(("--- ", "+++ ")):
                return None
        elif line != _NO_NEWLINE:
            body.append(line)
    if header is None:
        return None
    hunks.append(_Hunk(*header, tuple(body)))
    return hunks


def _structured_hunks(patch: object) -> list[_Hunk] | None:
    if not isinstance(patch, list) or not patch:
        return None
    hunks = []
    for value in patch:
        hunk = record_object(value)
        positions = [hunk.get(key) for key in ("oldStart", "oldLines", "newStart", "newLines")]
        lines = hunk.get("lines")
        if not all(type(position) is int and position >= 0 for position in positions):
            return None
        if not isinstance(lines, list) or not all(isinstance(line, str) for line in lines):
            return None
        hunks.append(_Hunk(*positions, tuple(line for line in lines if line != _NO_NEWLINE)))
    return hunks


def _python_symbols(text: str, changed_lines: list[int]) -> tuple[str, ...]:
    if not changed_lines or len(text) > _SYMBOL_LIMIT:
        return ()
    symbols: list[str] = []

    def visit(node: ast.AST, parent: str = "") -> None:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            name = f"{parent}.{node.name}" if parent else node.name
            start = min((item.lineno for item in node.decorator_list), default=node.lineno)
            first = bisect_left(changed_lines, start)
            if first == len(changed_lines) or changed_lines[first] > (node.end_lineno or node.lineno):
                return
            symbols.append(name)
            parent = name
        for child in ast.iter_child_nodes(node):
            visit(child, parent)

    try:
        visit(ast.parse(text))
    except (SyntaxError, ValueError, RecursionError):
        return ()
    return tuple(symbols)


def _symbols_from_original(original: str, hunks: list[_Hunk]) -> tuple[str, ...] | None:
    if len(original) > _SYMBOL_LIMIT:
        return None
    old_lines = _lines(original)
    new_lines: list[str] = []
    removed: list[int] = []
    added: list[int] = []
    old_index = 0
    for hunk in hunks:
        start = hunk.old_start - bool(hunk.old_count)
        if not old_index <= start <= len(old_lines):
            return None
        new_lines.extend(old_lines[old_index:start])
        if len(new_lines) != hunk.new_start - bool(hunk.new_count):
            return None
        old_index = start
        for line in hunk.lines:
            prefix, content = line[0], line[1:]
            if prefix != "+":
                if old_index >= len(old_lines) or old_lines[old_index] != content:
                    return None
                old_index += 1
            if prefix == "-":
                removed.append(old_index)
            else:
                new_lines.append(content)
                if prefix == "+":
                    added.append(len(new_lines))
    new_lines.extend(old_lines[old_index:])
    return _python_symbols(original, removed) + _python_symbols("\n".join(new_lines), added)


def _summarize_hunks(path: str, hunks: list[_Hunk] | None, original: object = None) -> FileChangeSummary | None:
    if hunks is None:
        return None
    old_end = new_end = 0
    for hunk in hunks:
        old_offset = hunk.old_start - bool(hunk.old_count)
        new_offset = hunk.new_start - bool(hunk.new_count)
        if not hunk.valid() or old_offset < old_end or new_offset < new_end:
            return None
        old_end, new_end = old_offset + hunk.old_count, new_offset + hunk.new_count

    symbols = ()
    if path.lower().endswith(".py") and isinstance(original, str):
        symbols = _symbols_from_original(original, hunks) or ()
    return FileChangeSummary(
        sum(line.startswith("+") for hunk in hunks for line in hunk.lines),
        sum(line.startswith("-") for hunk in hunks for line in hunk.lines),
        tuple(dict.fromkeys(symbols)),
    )


def _whole_file(path: str, content: object, *, created: bool) -> FileChangeSummary | None:
    if not isinstance(content, str):
        return None
    count = len(_lines(content))
    symbols: tuple[str, ...] = ()
    if path.lower().endswith(".py") and len(content) <= _SYMBOL_LIMIT:
        symbols = _python_symbols(content, list(range(1, count + 1)))
    return FileChangeSummary(count if created else 0, 0 if created else count, tuple(dict.fromkeys(symbols)))


def codex_file_change(path: str, operation: str, data: object) -> FileChangeSummary | None:
    change = record_object(data)
    if operation in ("create", "delete"):
        return _whole_file(path, change.get("content"), created=operation == "create")
    diff = change.get("unified_diff")
    return _summarize_hunks(path, _unified_hunks(diff)) if isinstance(diff, str) else None


def claude_file_change(path: str, operation: str, data: object) -> FileChangeSummary | None:
    result = record_object(data)
    if operation == "create":
        return _whole_file(path, result.get("content"), created=True)
    if operation == "edit":
        return _summarize_hunks(path, _structured_hunks(result.get("structuredPatch")), result.get("originalFile"))
    return None
