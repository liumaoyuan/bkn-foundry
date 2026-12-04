# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

from __future__ import annotations

from fractions import Fraction
import io
import json
import os
import subprocess
from typing import Any

from .config import MEDIA_FFPROBE_TIMEOUT_SECONDS, MAX_MEDIA_PIXELS


FFPROBE_BIN = os.getenv("FFPROBE_BIN", "ffprobe")
FFMPEG_BIN = os.getenv("FFMPEG_BIN", "ffmpeg")
BROWSER_VIDEO_CODECS = {"h264", "vp8", "vp9", "av1"}
BROWSER_AUDIO_CODECS = {"aac", "opus", "vorbis", "mp3"}
BROWSER_VIDEO_FORMATS = {"mp4", "webm", "ogg"}


def image_metadata(content: bytes) -> dict[str, Any]:
    from PIL import Image, ImageOps

    warnings: list[str] = []
    try:
        with Image.open(io.BytesIO(content)) as source:
            width, height = source.size
            if width * height > MAX_MEDIA_PIXELS:
                raise ValueError(
                    f"图片像素数 {width * height} 超过上限 {MAX_MEDIA_PIXELS}"
                )
            source.verify()
        with Image.open(io.BytesIO(content)) as source:
            original_size = source.size
            orientation = _exif_orientation(source)
            image = ImageOps.exif_transpose(source)
            corrected_size = image.size
            exif = _selected_exif(source)
            mode = image.mode
            image_format = source.format or ""
            image.load()
    except Exception as error:
        return {
            "metadata_status": "failed",
            "thumbnail_status": "not_created",
            "preview_status": "not_created",
            "validation_status": "failed",
            "warnings": [f"图片解码失败：{type(error).__name__}: {error}"],
        }
    return {
        "format": image_format,
        "width": corrected_size[0],
        "height": corrected_size[1],
        "original_width": original_size[0],
        "original_height": original_size[1],
        "mode": mode,
        "exif_orientation": orientation,
        "orientation_corrected": orientation not in (None, 1),
        "exif": exif,
        "metadata_status": "success",
        "thumbnail_status": "pending",
        "preview_status": "pending",
        "validation_status": "valid",
        "warnings": warnings,
    }


def image_previews(content: bytes) -> tuple[bytes, bytes]:
    from PIL import Image, ImageOps

    with Image.open(io.BytesIO(content)) as source:
        source.load()
        image = ImageOps.exif_transpose(source)
        if image.width * image.height > MAX_MEDIA_PIXELS:
            raise ValueError("图片像素数超过安全上限")
        thumbnail = _jpeg_preview(image, (320, 320))
        medium = _jpeg_preview(image, (1600, 1600))
    return thumbnail, medium


def _jpeg_preview(image, max_size: tuple[int, int]) -> bytes:
    from PIL import Image

    preview = image.copy()
    preview.thumbnail(max_size)
    if preview.mode in {"RGBA", "LA"} or (
        preview.mode == "P" and "transparency" in preview.info
    ):
        converted = preview.convert("RGBA")
        background = Image.new("RGB", converted.size, "white")
        background.paste(converted, mask=converted.getchannel("A"))
        preview = background
    else:
        preview = preview.convert("RGB")
    output = io.BytesIO()
    preview.save(output, format="JPEG", quality=86, optimize=True)
    return output.getvalue()


def _exif_orientation(image) -> int | None:
    try:
        return int(image.getexif().get(274) or 1)
    except (AttributeError, TypeError, ValueError):
        return None


def _selected_exif(image) -> dict[str, Any]:
    names = {
        271: "make",
        272: "model",
        306: "datetime",
        36867: "datetime_original",
        34853: "gps",
    }
    result: dict[str, Any] = {}
    try:
        exif = image.getexif()
        for key, name in names.items():
            value = exif.get(key)
            if value not in (None, ""):
                result[name] = str(value)
    except (AttributeError, TypeError, ValueError):
        return {}
    return result


def video_metadata(content: bytes) -> dict[str, Any]:
    warnings: list[str] = []
    try:
        payload = _ffprobe_payload(content)
    except Exception as error:
        return {
            "metadata_status": "failed",
            "validation_status": "failed",
            "preview_status": "unsupported",
            "transcode_status": "not_started",
            "decode_status": "failed",
            "warnings": [
                "ffprobe 无法解码该视频，文件可能损坏、编码不受支持或伪装成媒体文件："
                f"{type(error).__name__}: {error}"
            ],
        }
    streams = [
        item for item in payload.get("streams", []) if isinstance(item, dict)
    ]
    video = next(
        (item for item in streams if item.get("codec_type") == "video"),
        None,
    )
    audio_streams = [
        item for item in streams if item.get("codec_type") == "audio"
    ]
    if video is None:
        return {
            "metadata_status": "failed",
            "validation_status": "failed",
            "preview_status": "unsupported",
            "transcode_status": "not_started",
            "decode_status": "failed",
            "warnings": ["文件中未检测到视频轨，不能作为视频入库。"],
        }
    format_info = payload.get("format") or {}
    format_name = str(format_info.get("format_name") or "")
    video_codec = str(video.get("codec_name") or "")
    audio_codecs = [
        str(item.get("codec_name") or "") for item in audio_streams
    ]
    compatible_format = any(
        item in format_name.casefold().split(",")
        for item in BROWSER_VIDEO_FORMATS
    )
    compatible = (
        compatible_format
        and video_codec.casefold() in BROWSER_VIDEO_CODECS
        and all(
            codec.casefold() in BROWSER_AUDIO_CODECS
            for codec in audio_codecs
        )
    )
    width = _integer(video.get("width"))
    height = _integer(video.get("height"))
    rotation = _rotation(video)
    if rotation in {90, -90, 270}:
        width, height = height, width
    if not compatible:
        warnings.append(
            "当前视频容器或编码不能保证浏览器直接播放，将尝试生成 H.264 MP4 预览。"
        )
    return {
        "format": format_name,
        "container": str(format_info.get("format_long_name") or format_name),
        "duration_seconds": _float(format_info.get("duration")),
        "size": _integer(format_info.get("size")),
        "bit_rate": _integer(format_info.get("bit_rate")),
        "width": width,
        "height": height,
        "codec": video_codec,
        "profile": str(video.get("profile") or ""),
        "frame_rate": _fraction(video.get("avg_frame_rate")),
        "pixel_format": str(video.get("pix_fmt") or ""),
        "rotation": rotation,
        "audio_stream_count": len(audio_streams),
        "audio_codecs": audio_codecs,
        "has_audio": bool(audio_streams),
        "browser_preview_supported": compatible,
        "metadata_status": "success",
        "validation_status": "valid",
        "decode_status": "success",
        "preview_status": "native" if compatible else "pending",
        "transcode_status": "not_needed" if compatible else "pending",
        "warnings": warnings,
    }


def video_cover_frame(content: bytes) -> bytes:
    command = [
        FFMPEG_BIN,
        "-v",
        "error",
        "-i",
        "pipe:0",
        "-frames:v",
        "1",
        "-vf",
        "scale='min(1280,iw)':-2",
        "-f",
        "image2pipe",
        "-vcodec",
        "mjpeg",
        "pipe:1",
    ]
    result = subprocess.run(
        command,
        input=content,
        capture_output=True,
        timeout=MEDIA_FFPROBE_TIMEOUT_SECONDS,
        check=False,
    )
    if result.returncode != 0 or not result.stdout:
        raise RuntimeError(
            result.stderr.decode("utf-8", errors="replace")[:500]
            or "ffmpeg 未生成封面帧"
        )
    return result.stdout


def video_browser_preview(content: bytes) -> bytes:
    command = [
        FFMPEG_BIN,
        "-v",
        "error",
        "-i",
        "pipe:0",
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-c:a",
        "aac",
        "-movflags",
        "frag_keyframe+empty_moov",
        "-f",
        "mp4",
        "pipe:1",
    ]
    result = subprocess.run(
        command,
        input=content,
        capture_output=True,
        timeout=MEDIA_FFPROBE_TIMEOUT_SECONDS,
        check=False,
    )
    if result.returncode != 0 or not result.stdout:
        raise RuntimeError(
            result.stderr.decode("utf-8", errors="replace")[:500]
            or "ffmpeg 未生成兼容预览"
        )
    return result.stdout


def _ffprobe_payload(content: bytes) -> dict[str, Any]:
    command = [
        FFPROBE_BIN,
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        "pipe:0",
    ]
    result = subprocess.run(
        command,
        input=content,
        capture_output=True,
        timeout=MEDIA_FFPROBE_TIMEOUT_SECONDS,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            result.stderr.decode("utf-8", errors="replace")[:500]
            or "ffprobe 解码失败"
        )
    payload = json.loads(result.stdout.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("ffprobe 返回值不是对象")
    return payload


def _integer(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float(value: Any) -> float | None:
    try:
        return round(float(value), 3)
    except (TypeError, ValueError):
        return None


def _fraction(value: Any) -> float | None:
    try:
        fraction = Fraction(str(value))
        return round(float(fraction), 3) if fraction.denominator else None
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def _rotation(video: dict[str, Any]) -> int | None:
    try:
        rotation = video.get("tags", {}).get("rotate")
        if rotation is not None:
            return int(float(rotation))
    except (AttributeError, TypeError, ValueError):
        pass
    for side_data in video.get("side_data_list", []) or []:
        if not isinstance(side_data, dict):
            continue
        try:
            return int(float(side_data["rotation"]))
        except (KeyError, TypeError, ValueError):
            continue
    return None
