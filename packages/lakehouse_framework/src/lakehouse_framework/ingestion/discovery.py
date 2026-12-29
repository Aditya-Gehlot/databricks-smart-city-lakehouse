"""Bounded driver-side discovery for native local, Volume and Workspace files."""

import os
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from pathlib import Path

from lakehouse_framework.common.exceptions import StorageError, ValidationError
from lakehouse_framework.common.helpers import to_json_serializable
from lakehouse_framework.common.validators import validate_positive_integer, validate_source_path
from lakehouse_framework.config import DatasetConfig

SUPPORTED_FORMATS = frozenset({"csv", "json", "parquet"})


def identify_format(path: str | Path) -> str:
    suffix = Path(path).suffix.lower().lstrip(".")
    if suffix == "jsonl":
        suffix = "json"
    if suffix not in SUPPORTED_FORMATS:
        raise ValidationError("File suffix is not CSV, JSON/JSONL or Parquet.")
    return suffix


@dataclass(frozen=True)
class DiscoveredFile:
    path: str
    relative_path: str
    format: str
    size_bytes: int
    modified_at: datetime

    def to_dict(self) -> dict:
        return to_json_serializable(asdict(self))


@dataclass(frozen=True)
class FileInventory:
    root: str
    files: tuple[DiscoveredFile, ...]

    @property
    def total_size_bytes(self) -> int:
        return sum(file.size_bytes for file in self.files)

    def to_dict(self) -> dict:
        return {
            "root": self.root,
            "file_count": len(self.files),
            "total_size_bytes": self.total_size_bytes,
            "files": [file.to_dict() for file in self.files],
        }


class FileDiscovery:
    def discover_dataset(self, configuration: DatasetConfig, **options) -> FileInventory:
        if configuration.source.type != "file":
            raise ValidationError("File discovery requires a file source.")
        return self.discover(
            configuration.source.path, formats=(configuration.source.format,), **options
        )

    def discover(
        self,
        source: str | Path,
        *,
        pattern: str = "*",
        recursive: bool = False,
        formats: tuple[str, ...] = ("csv", "json", "parquet"),
        include_hidden: bool = False,
        max_files: int = 10000,
        max_entries: int = 100000,
        max_depth: int = 32,
    ) -> FileInventory:
        if not isinstance(source, (str, Path)):
            raise ValidationError("Discovery requires a string or native Path.")
        validate_source_path(str(source))
        if "://" in str(source) or str(source).startswith("dbfs:"):
            raise ValidationError("Discovery requires a native filesystem path such as /Volumes/.")
        if not isinstance(pattern, str) or not pattern or "\\" in pattern:
            raise ValidationError("Selection pattern must be a non-empty forward-slash pattern.")
        if not isinstance(recursive, bool) or not isinstance(include_hidden, bool):
            raise ValidationError("Discovery flags must be booleans.")
        if (
            not isinstance(formats, (tuple, list))
            or not formats
            or any(
                not isinstance(value, str) or value not in SUPPORTED_FORMATS for value in formats
            )
        ):
            raise ValidationError("Discovery formats must contain supported file formats.")
        for value in (max_files, max_entries, max_depth):
            validate_positive_integer(value, "discovery limit")
        files: list[DiscoveredFile] = []

        def scan_error(error):
            raise error

        try:
            root = Path(source)
            if root.is_symlink():
                raise ValidationError("Discovery roots cannot be symbolic links.")
            root = root.resolve(strict=True)
            if root.is_file():
                candidates = iter([root])
                parent = root.parent
            elif root.is_dir():
                parent = root

                def walk():
                    scanned = 0
                    for directory, directories, names in os.walk(
                        root, followlinks=False, onerror=scan_error
                    ):
                        current = Path(directory)
                        scanned += len(directories) + len(names)
                        if scanned > max_entries:
                            raise ValidationError("Discovery scanned-entry limit exceeded.")
                        depth = len(current.relative_to(root).parts)
                        directories[:] = [
                            name
                            for name in directories
                            if not (current / name).is_symlink()
                            and (include_hidden or not name.startswith((".", "_")))
                        ]
                        if not recursive:
                            directories.clear()
                        elif directories and depth >= max_depth:
                            raise ValidationError("Discovery directory depth limit exceeded.")
                        yield from (current / name for name in names)

                candidates = walk()
            else:
                raise ValidationError("Discovery source must be a regular file or directory.")
            for index, path in enumerate(candidates, start=1):
                if index > max_entries:
                    raise ValidationError("Discovery scanned-entry limit exceeded.")
                relative = path.relative_to(parent)
                if path.is_symlink() or not path.is_file():
                    continue
                if not include_hidden and any(
                    part.startswith((".", "_")) for part in relative.parts
                ):
                    continue
                if not fnmatchcase(relative.as_posix(), pattern):
                    continue
                suffix = path.suffix.lower().lstrip(".")
                file_format = "json" if suffix == "jsonl" else suffix
                if file_format not in formats:
                    continue
                stat = path.stat()
                files.append(
                    DiscoveredFile(
                        str(path),
                        relative.as_posix(),
                        file_format,
                        stat.st_size,
                        datetime.fromtimestamp(stat.st_mtime, UTC),
                    )
                )
                if len(files) > max_files:
                    raise ValidationError("Discovery selected-file limit exceeded.")
        except OSError:
            raise StorageError("Source discovery failed; verify path accessibility.") from None
        return FileInventory(str(root), tuple(sorted(files, key=lambda file: file.relative_path)))
