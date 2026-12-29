import ntpath
import shlex

from backend.providers.adapter import TerminalActivity

_COMMAND = TerminalActivity("command")
_TEST_SUBCOMMANDS = frozenset({"npm", "pnpm", "yarn", "cargo", "go", "dotnet"})
_SHELL_ARGUMENTS = {
    "bash": frozenset({"-c", "-lc"}),
    "sh": frozenset({"-c", "-lc"}),
    "pwsh": frozenset({"-command", "-c"}),
    "powershell": frozenset({"-command", "-c"}),
    "cmd": frozenset({"/c"}),
}


def _program(token: str) -> str:
    return ntpath.basename(token).lower().removesuffix(".exe").removesuffix(".cmd")


def _tokens(command: str) -> list[str]:
    if any(char in command for char in ";&|\r\n`$<>"):
        return []
    try:
        return shlex.split(command, posix=False)
    except ValueError:
        return []


def terminal_activity(command: object) -> TerminalActivity:
    if isinstance(command, str):
        argv = _tokens(command)
    elif isinstance(command, list) and all(isinstance(token, str) for token in command):
        argv = command
    else:
        return _COMMAND
    if not argv:
        return _COMMAND

    program = _program(argv[0].strip("\"'"))
    if program in _SHELL_ARGUMENTS and len(argv) >= 3 and argv[-2].lower() in _SHELL_ARGUMENTS[program]:
        argv = _tokens(argv[-1])
    if argv[:2] == ["uv", "run"]:
        argv = argv[2:]
        if argv and argv[0] == "--locked":
            argv = argv[1:]
    if not argv:
        return _COMMAND

    program = _program(argv[0].strip("\"'"))
    if any(token in ("-h", "--help", "--version", "--collect-only", "--co") for token in argv[1:]):
        return _COMMAND
    if program == "pytest":
        return TerminalActivity("test", "pytest")
    if program in ("python", "python3", "py") and argv[1:2] == ["-m"]:
        if argv[2:3] == ["pytest"]:
            return TerminalActivity("test", "pytest")
        if argv[2:3] == ["unittest"]:
            return TerminalActivity("test", "unittest")
    if program in _TEST_SUBCOMMANDS and (
        argv[1:2] == ["test"] or (program in ("npm", "pnpm", "yarn") and argv[1:3] == ["run", "test"])
    ):
        return TerminalActivity("test", program)
    return _COMMAND
