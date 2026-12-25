"""Writing files."""

from pathlib import Path


def write_atomically(path: Path, content: str | bytes) -> None:
    """Write next to the target and rename, so that nobody ever reads half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    temporary.write_bytes(content.encode("utf-8") if isinstance(content, str) else content)
    temporary.replace(path)
