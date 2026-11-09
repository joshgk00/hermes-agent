"""Immutable public task attachments for the existing protected stdin seam."""
from contextlib import ExitStack
import hashlib
import os
from pathlib import Path
import re
import stat


_FIELDS = {"task_id", "plan_digest", "attachment_id", "sha256", "size", "trailing_lf"}


def _read_attachment(path, size):
    # Open every component relative to its pinned parent: neither a symlink nor a
    # rename between validation and open may redirect the read outside the tree.
    if (not path.is_absolute() or ".." in path.parts
            or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY")):
        raise ValueError("Artifact requires a contained no-follow local path")
    with ExitStack() as stack:
        directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = os.open(path.anchor, directory_flags)
        stack.callback(os.close, fd)
        for part in path.parts[1:-1]:
            fd = os.open(part, directory_flags, dir_fd=fd)
            stack.callback(os.close, fd)
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        stack.callback(os.close, fd)
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size != size:
            raise ValueError("Artifact must be an exact-length single-link regular attachment")
        data = bytearray()
        while len(data) <= size:
            block = os.read(fd, size + 1 - len(data))
            if not block:
                break
            data.extend(block)
        after = os.fstat(fd)
        changed = any(getattr(before, key) != getattr(after, key) for key in (
            "st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns", "st_nlink"))
        if changed or len(data) != size:
            raise ValueError("Artifact changed while reading")
        return bytes(data)


def resolve_artifact_stdin(binding, state):
    """Called only by the workflow provider, after terminal admission/authorization."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kc

    if not isinstance(binding, dict) or set(binding) != _FIELDS:
        raise ValueError("Exact public artifact binding required")
    tid = state["task_id"]
    if (binding["task_id"] != tid or os.environ.get("HERMES_KANBAN_TASK") != tid
            or binding["plan_digest"] != state["plan"]["plan_digest"]
            or not re.fullmatch(r"[0-9a-f]{64}", str(binding["sha256"]))
            or type(binding["attachment_id"]) is not int or binding["attachment_id"] <= 0
            or type(binding["size"]) is not int or not 0 < binding["size"] <= 1_048_576
            or type(binding["trailing_lf"]) is not bool):
        raise ValueError("Artifact does not match the task, plan or byte contract")
    with kc.connect_closing() as conn:
        row = conn.execute("SELECT * FROM task_attachments WHERE id=? AND task_id=?",
                           (binding["attachment_id"], tid)).fetchone()
        if row is None or row["size"] != binding["size"]:
            raise ValueError("Exact same-task attachment required")
        name = row["filename"]
        if not name or name in {".", ".."} or Path(name).name != name or "\\" in name:
            raise ValueError("Artifact filename must be a single path component")
        path = kb.task_attachments_dir(tid) / name
        if row["stored_path"] != str(path):
            raise ValueError("Artifact must be stored in this task's attachment directory")
        data = _read_attachment(path, binding["size"])
    if (hashlib.sha256(data).hexdigest() != binding["sha256"]
            or data.endswith(b"\n") != binding["trailing_lf"]):
        raise ValueError("Artifact hash or trailing LF differs from the public byte contract")
    # Decode only after verification; the terminal re-encodes UTF-8 unchanged.
    return data.decode("utf-8")
