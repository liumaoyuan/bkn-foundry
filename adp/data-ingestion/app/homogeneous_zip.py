from __future__ import annotations

import io
import stat
from dataclasses import dataclass
from pathlib import PurePosixPath
from zipfile import BadZipFile, ZipFile

from .dataset_naming import data_type_group_for_file
from .file_inspector import detect_file_type


MAX_ARCHIVE_ENTRIES = 500
MAX_ARCHIVE_MEMBER_BYTES = 128 * 1024 * 1024
MAX_ARCHIVE_UNCOMPRESSED_BYTES = 256 * 1024 * 1024
MAX_COMPRESSION_RATIO = 500

IGNORED_ARCHIVE_NAMES = {".DS_Store", "Thumbs.db"}


@dataclass(frozen=True)
class HomogeneousZipMember:
    path: str
    filename: str
    content: bytes
    file_type: str
    media_type: str
    data_type_group: str


@dataclass(frozen=True)
class HomogeneousZipArchive:
    members: list[HomogeneousZipMember]
    data_type_group: str
    ignored_files: list[str]
    uncompressed_size: int


def _normalized_member_path(value: str) -> str:
    raw = str(value or "").replace("\\", "/").strip()
    if not raw:
        raise ValueError("ZIP 中存在空文件名")
    if raw.startswith("/") or ":" in raw:
        raise ValueError(f"ZIP 包含不安全路径：{raw}")
    path = PurePosixPath(raw)
    if any(part in {"..", ""} for part in path.parts):
        raise ValueError(f"ZIP 包含路径穿越：{raw}")
    return path.as_posix()


def _is_ignored_member(path: str) -> bool:
    parts = PurePosixPath(path).parts
    return (
        bool(parts and parts[0] == "__MACOSX")
        or PurePosixPath(path).name in IGNORED_ARCHIVE_NAMES
    )


def expand_homogeneous_zip(
    filename: str,
    content: bytes,
    *,
    allowed_groups: set[str] | None = None,
    ignored_names: set[str] | None = None,
) -> HomogeneousZipArchive:
    """Expand a ZIP only when every usable member belongs to one data group."""

    ignored_names = ignored_names or set()
    ignored_files: list[str] = []
    members: list[HomogeneousZipMember] = []
    groups: set[str] = set()
    total_uncompressed = 0

    try:
        with ZipFile(io.BytesIO(content)) as archive:
            infos = archive.infolist()
            if len(infos) > MAX_ARCHIVE_ENTRIES:
                raise ValueError(
                    f"ZIP 文件数超过 {MAX_ARCHIVE_ENTRIES} 个，请拆分后上传"
                )
            for member in infos:
                if member.is_dir():
                    continue
                path = _normalized_member_path(member.filename)
                if _is_ignored_member(path):
                    ignored_files.append(path)
                    continue
                if member.flag_bits & 0x1:
                    raise ValueError(f"ZIP 内文件已加密，暂不支持：{path}")
                mode = (member.external_attr >> 16) & 0xFFFF
                if stat.S_ISLNK(mode):
                    raise ValueError(f"ZIP 内不允许符号链接：{path}")
                if PurePosixPath(path).suffix.lower() == ".zip":
                    raise ValueError(f"暂不支持 ZIP 内嵌套压缩包：{path}")
                if PurePosixPath(path).name in ignored_names:
                    ignored_files.append(path)
                    continue
                if member.file_size > MAX_ARCHIVE_MEMBER_BYTES:
                    raise ValueError(f"ZIP 内单个文件超过大小限制：{path}")
                total_uncompressed += member.file_size
                if total_uncompressed > MAX_ARCHIVE_UNCOMPRESSED_BYTES:
                    raise ValueError(
                        f"ZIP 解压后总大小超过 "
                        f"{MAX_ARCHIVE_UNCOMPRESSED_BYTES // (1024 * 1024)} MB 限制"
                    )
                if (
                    member.compress_size > 0
                    and member.file_size / member.compress_size
                    > MAX_COMPRESSION_RATIO
                ):
                    raise ValueError(f"ZIP 内文件压缩比异常，已拒绝：{path}")

                member_content = archive.read(member)
                if len(member_content) != member.file_size:
                    raise ValueError(f"ZIP 内文件大小与目录声明不一致：{path}")
                file_type, media_type = detect_file_type(path, member_content)
                group = data_type_group_for_file(file_type)
                if file_type == "unknown" or group == "unknown":
                    raise ValueError(f"ZIP 内包含不支持的文件类型：{path}")
                groups.add(group)
                if len(groups) > 1:
                    labels = "、".join(sorted(groups))
                    raise ValueError(
                        "暂不支持混合类型 ZIP，请确保包内文件属于同一数据组；"
                        f"当前检测到：{labels}"
                    )
                members.append(
                    HomogeneousZipMember(
                        path=path,
                        filename=PurePosixPath(path).name,
                        content=member_content,
                        file_type=file_type,
                        media_type=media_type,
                        data_type_group=group,
                    )
                )
    except BadZipFile as error:
        raise ValueError("ZIP 文件损坏或格式不正确") from error

    if not members:
        ignored_suffix = (
            f"；已忽略：{'、'.join(ignored_files)}" if ignored_files else ""
        )
        raise ValueError(f"ZIP 内没有可处理的文件{ignored_suffix}")
    group = next(iter(groups))
    if allowed_groups is not None and group not in allowed_groups:
        raise ValueError(
            f"{filename} 的数据组 {group} 不受当前入口支持"
        )
    return HomogeneousZipArchive(
        members=members,
        data_type_group=group,
        ignored_files=ignored_files,
        uncompressed_size=total_uncompressed,
    )
