from email.header import Header

from app.upload_names import safe_upload_filename


def test_safe_upload_filename_decodes_rfc2047_chinese_name() -> None:
    encoded = Header("射击公告原始数据.zip", "utf-8").encode()

    assert safe_upload_filename(encoded) == "射击公告原始数据.zip"


def test_safe_upload_filename_strips_paths_and_control_characters() -> None:
    assert safe_upload_filename("../unsafe\x00report.zip") == "unsafe_report.zip"
    assert safe_upload_filename(r"C:\temp\report.zip") == "report.zip"


def test_safe_upload_filename_uses_fallback_for_empty_name() -> None:
    assert safe_upload_filename("", "report.zip") == "report.zip"
