import os
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True, slots=True)
class IDEInstallation:
    id: str
    name: str
    executable: str


@dataclass(frozen=True, slots=True)
class _Locations:
    platform: str
    path_directories: tuple[Path, ...]
    home: Path
    local_app_data: Path | None
    program_files: tuple[Path, ...]


class IDEAdapter(Protocol):
    @property
    def id(self) -> str: ...

    def detect(self, locations: _Locations) -> IDEInstallation | None: ...

    def accepts_executable(self, path: Path) -> bool: ...

    def open_arguments(self, path: Path, line: int | None) -> tuple[list[str], int | None]: ...


def _exists(path: Path) -> bool:
    try:
        return path.is_file() and os.access(path, os.X_OK)
    except OSError:
        return False


@dataclass(frozen=True, slots=True)
class _DesktopIDE:
    id: str
    name: str
    command: str
    windows_executable: str
    windows_patterns: tuple[str, ...]
    mac_patterns: tuple[str, ...] = ()
    linux_patterns: tuple[str, ...] = ()
    windows_shim: bool = False
    jetbrains: bool = False

    def detect(self, locations: _Locations) -> IDEInstallation | None:
        for path in self._candidates(locations):
            if _exists(path):
                return IDEInstallation(self.id, self.name, str(path))
        return None

    def accepts_executable(self, path: Path) -> bool:
        if sys.platform == "win32":
            return path.name.lower() == self.windows_executable.lower()
        if not (self.mac_patterns or self.linux_patterns):
            return False
        accepted = {self.command}
        if self.jetbrains:
            accepted.add(f"{self.command}.sh")
        if sys.platform == "darwin":
            accepted.update(Path(pattern).name for pattern in self.mac_patterns)
        return path.name in accepted

    def open_arguments(self, path: Path, line: int | None) -> tuple[list[str], int | None]:
        if self.id == "visual-studio":
            return ["/Edit", str(path)], None
        if line is not None:
            if self.jetbrains:
                return ["--line", str(line), str(path)], line
            return ["--goto", f"{path}:{line}"], line
        return [str(path)], None

    def _on_path(self, locations: _Locations) -> Iterator[Path]:
        for directory in locations.path_directories:
            if locations.platform == "win32":
                yield directory / self.windows_executable
                if self.windows_shim and directory.name.lower() == "bin":
                    if (directory / f"{self.command}.cmd").is_file():
                        yield directory.parent / self.windows_executable
            else:
                yield directory / self.command
                if self.jetbrains:
                    yield directory / f"{self.command}.sh"

    def _candidates(self, locations: _Locations) -> Iterator[Path]:
        if locations.platform != "win32" and not (self.mac_patterns or self.linux_patterns):
            return
        yield from self._on_path(locations)

        if locations.platform == "win32":
            roots = list(locations.program_files)
            if locations.local_app_data is not None:
                roots.insert(0, locations.local_app_data / "Programs")
            for root in roots:
                for pattern in self.windows_patterns:
                    yield from sorted(root.glob(pattern), reverse=True)
            if self.jetbrains and locations.local_app_data is not None:
                toolbox = locations.local_app_data / "JetBrains" / "Toolbox" / "apps"
                for depth in ("bin", "*/bin", "*/*/bin"):
                    yield from sorted(toolbox.glob(f"{self.command}*/{depth}/{self.windows_executable}"), reverse=True)
        elif locations.platform == "darwin":
            for root in (locations.home / "Applications", Path("/Applications")):
                for pattern in self.mac_patterns:
                    yield from sorted(root.glob(pattern), reverse=True)
        elif locations.platform.startswith("linux"):
            for pattern in self.linux_patterns:
                yield from sorted(Path("/").glob(pattern), reverse=True)
            if self.jetbrains:
                toolbox = locations.home / ".local" / "share" / "JetBrains" / "Toolbox" / "apps"
                for depth in ("*/bin", "*/*/bin", "*/*/*/bin"):
                    yield from sorted(toolbox.glob(f"{depth}/{self.command}.sh"), reverse=True)


def _jetbrains(id: str, name: str, command: str) -> _DesktopIDE:
    executable = f"{command}64.exe"
    return _DesktopIDE(
        id, name, command, executable,
        windows_patterns=(f"JetBrains/{name}*/bin/{executable}", f"{name}*/bin/{executable}"),
        mac_patterns=(f"{name}*.app/Contents/MacOS/{command}",),
        linux_patterns=(f"opt/{command}*/bin/{command}.sh", f"opt/jetbrains/{command}*/bin/{command}.sh"),
        jetbrains=True,
    )


_ADAPTERS: tuple[IDEAdapter, ...] = (
    _DesktopIDE(
        "vscode", "Visual Studio Code", "code", "Code.exe",
        windows_patterns=("Microsoft VS Code/Code.exe",),
        mac_patterns=("Visual Studio Code.app/Contents/Resources/app/bin/code",),
        linux_patterns=("usr/share/code/bin/code", "snap/bin/code"),
        windows_shim=True,
    ),
    _DesktopIDE(
        "cursor", "Cursor", "cursor", "Cursor.exe",
        windows_patterns=("cursor/Cursor.exe",),
        mac_patterns=("Cursor.app/Contents/Resources/app/bin/cursor", "Cursor.app/Contents/MacOS/Cursor"),
        linux_patterns=("usr/share/cursor/bin/cursor", "opt/Cursor/cursor"),
        windows_shim=True,
    ),
    _DesktopIDE(
        "visual-studio", "Visual Studio", "devenv", "devenv.exe",
        windows_patterns=("Microsoft Visual Studio/*/*/Common7/IDE/devenv.exe",),
    ),
    _jetbrains("intellij-idea", "IntelliJ IDEA", "idea"),
    _jetbrains("pycharm", "PyCharm", "pycharm"),
    _jetbrains("webstorm", "WebStorm", "webstorm"),
    _jetbrains("rider", "Rider", "rider"),
    _jetbrains("goland", "GoLand", "goland"),
    _jetbrains("clion", "CLion", "clion"),
    _jetbrains("phpstorm", "PhpStorm", "phpstorm"),
)


def discover_ides() -> list[IDEInstallation]:
    local_app_data = Path(os.environ["LOCALAPPDATA"]) if os.environ.get("LOCALAPPDATA") else None
    program_files = tuple(
        root for key in ("ProgramW6432", "ProgramFiles", "ProgramFiles(x86)")
        if (entry := os.environ.get(key)) and (root := Path(entry)).is_absolute()
    )
    locations = _Locations(
        sys.platform,
        tuple(path for entry in os.get_exec_path() if (path := Path(entry.strip('"'))).is_absolute()),
        Path.home(),
        local_app_data if local_app_data is not None and local_app_data.is_absolute() else None,
        program_files,
    )
    return [installation for adapter in _ADAPTERS if (installation := adapter.detect(locations)) is not None]


def validate_manual_executable(ide_id: str, executable: str) -> str | None:
    adapter = next((item for item in _ADAPTERS if item.id == ide_id), None)
    path = Path(executable)
    if adapter is None or "\0" in executable or not path.is_absolute():
        return None
    if sys.platform == "win32" and len(path.drive) != 2:
        return None
    if not adapter.accepts_executable(path):
        return None
    try:
        resolved = path.resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return None
    if sys.platform == "win32" and len(resolved.drive) != 2:
        return None
    if adapter.accepts_executable(resolved) and _exists(resolved):
        return str(resolved)
    return None


def ide_open_command(
    ide_id: str, executable: str | None, path: Path, line: int | None
) -> tuple[list[str], int | None] | None:
    adapter = next((item for item in _ADAPTERS if item.id == ide_id), None)
    if adapter is None:
        return None
    if executable is not None:
        executable = validate_manual_executable(ide_id, executable)
    else:
        installation = next((item for item in discover_ides() if item.id == ide_id), None)
        executable = installation.executable if installation is not None else None
        if executable is not None and sys.platform == "win32":
            executable = validate_manual_executable(ide_id, executable)
    if executable is None:
        return None
    arguments, supported_line = adapter.open_arguments(path, line)
    return [executable, *arguments], supported_line
