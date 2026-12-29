import ntpath
import os
import posixpath
from dataclasses import dataclass, field
from string import ascii_letters


@dataclass(frozen=True, slots=True)
class ProjectIdentity:
    normalized_cwd: str
    display_name: str = field(compare=False)


def _windows_path(cwd: str) -> str | None:
    path = cwd.replace("/", "\\")
    if path.lower().startswith("\\\\?\\unc\\"):
        path = "\\\\" + path[8:]
    elif path.startswith("\\\\?\\"):
        path = path[4:]
        if path.startswith("\\"):
            return None
    elif path.startswith("\\\\.\\"):
        return None

    drive, _ = ntpath.splitdrive(path)
    if drive.startswith("\\\\"):
        server, _, share = drive[2:].partition("\\")
        if not server or not share or server in (".", "..", "?") or share in (".", ".."):
            return None
    elif len(drive) != 2 or drive[0] not in ascii_letters or drive[1] != ":":
        return None
    if not ntpath.isabs(path):
        return None

    normalized = ntpath.normpath(path)
    if drive.startswith("\\\\") and normalized.rstrip("\\") == drive:
        return drive + "\\"
    return normalized


def identify_project(initial_cwd: str | None) -> ProjectIdentity | None:
    """Adapter'ın doğruladığı başlangıç klasöründen proje kimliğini üretir."""
    if not initial_cwd or "\0" in initial_cwd:
        return None

    if os.name == "nt":
        path = _windows_path(initial_cwd)
        if path is None:
            return None
        name = ntpath.basename(path) or ntpath.splitdrive(path)[0].rsplit("\\", 1)[-1]
        return ProjectIdentity(ntpath.normcase(path), name)

    if not posixpath.isabs(initial_cwd):
        return None
    path = posixpath.normpath(initial_cwd)
    return ProjectIdentity(path, posixpath.basename(path) or path)


def identify_file(file_path: str | None, cwd: str | None) -> str | None:
    """Dosya yolu ve varsa olayın çalışma klasöründen tam yol kimliğini üretir."""
    if not file_path or not file_path.strip() or "\0" in file_path:
        return None

    path_rules = ntpath if os.name == "nt" else posixpath
    if path_rules.basename(file_path) in ("", ".", ".."):
        return None

    identity = identify_project(file_path)
    if identity is None:
        if path_rules.isabs(file_path):
            return None
        if os.name == "nt" and (ntpath.splitdrive(file_path)[0] or file_path.startswith(("\\", "/"))):
            return None
        directory = identify_project(cwd)
        if directory is None:
            return None
        identity = identify_project(path_rules.join(directory.normalized_cwd, file_path))
        if identity is None:
            return None

    path = identity.normalized_cwd
    if os.name == "nt" and ntpath.isreserved(ntpath.splitdrive(path)[1]):
        return None
    return path
