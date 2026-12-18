"""番号提取器单元测试（有码/无横杠/FC2/Tokyo-Hot/加勒比/一本道/Heyzo/分卷/标签/黑名单）。"""

from __future__ import annotations

import pytest

from mc_metatube_library.parser import extract_code, normalize_manual_code


@pytest.mark.parametrize(
    ("filename", "expected_code", "expected_cat"),
    [
        ("SSIS-001.mp4", "SSIS-001", "standard"),
        ("[hhd800.com@]ABP_123.mkv", "ABP-123", "standard"),
        ("4k2.com@IPZZ 045 1080p.mp4", "IPZZ-045", "standard"),
        ("SSIS001.mp4", "SSIS-001", "standard"),
        ("mide777-C.mkv", "MIDE-777", "standard"),
        ("FC2-PPV-1234567.mp4", "FC2-PPV-1234567", "fc2"),
        ("fc2_ppv_7654321_uncensored.mkv", "FC2-PPV-7654321", "fc2"),
        ("FC2-987654.mp4", "FC2-PPV-987654", "fc2"),
        ("Tokyo-Hot-n0456.mp4", "n0456", "tokyo_hot"),
        ("k1234.mkv", "k1234", "tokyo_hot"),
        ("carib-012324-001.mp4", "012324-001", "caribbeancom"),
        ("021523-789.mkv", "021523-789", "caribbeancom"),
        ("1pondo-031424_001.mp4", "031424_001", "1pondo"),
        ("041223_123.mp4", "041223_123", "1pondo"),
        ("HEYZO-2345.mp4", "HEYZO-2345", "heyzo"),
        ("10musume-051223_01.mp4", "051223_01", "10musume"),
        ("259LUXU-1234.mp4", "259LUXU-1234", "special"),
        ("300MIUM-789.mkv", "300MIUM-789", "special"),
        ("T28-555.mp4", "T28-555", "special"),
        ("S2MBD-012.mkv", "S2MBD-012", "special"),
    ],
)
def test_extract_code_rules(filename: str, expected_code: str, expected_cat: str) -> None:
    res = extract_code(filename)
    assert res.matched
    assert res.norm_code == expected_code
    assert res.category == expected_cat


def test_tags_and_multiparts() -> None:
    p1 = extract_code("[Thz.la]SSIS-123-UC-CD1.mp4")
    assert p1.norm_code == "SSIS-123"
    assert p1.part_index == 1
    assert p1.has_csub is True
    assert p1.is_uncensored is True
    assert p1.is_cracked is True

    p2 = extract_code("SSIS-123 Part 2 中文字幕.mkv")
    assert p2.norm_code == "SSIS-123"
    assert p2.part_index == 2
    assert p2.has_csub is True

    p3 = extract_code("PRED-456-C.mp4")
    assert p3.norm_code == "PRED-456"
    assert p3.has_csub is True
    assert p3.part_index is None

    p4 = extract_code("PRED-456-B.mp4")
    assert p4.norm_code == "PRED-456"
    assert p4.part_index == 2


def test_parent_folder_fallback() -> None:
    res = extract_code("cd2.mp4", "/media/video/MIDV-321-C/cd2.mp4")
    assert res.matched
    assert res.norm_code == "MIDV-321"
    assert res.part_index == 2
    assert res.has_csub is True


@pytest.mark.parametrize(
    "noise_name",
    [
        "1080P.X264.HEVC.AAC.mp4",
        "my_holiday_2025_2160p_h265_60fps.mkv",
        "sample_video_avc_hdr10.mp4",
        "H265-2024-WEB-DL.mkv",
        "无番号家庭录像.mp4",
    ],
)
def test_blacklist_prevents_false_positives(noise_name: str) -> None:
    res = extract_code(noise_name)
    assert not res.matched
    assert res.norm_code is None


def test_normalize_manual_code() -> None:
    assert normalize_manual_code("  ssis001 ") == "SSIS-001"
    assert normalize_manual_code("fc2 ppv 1234567") == "FC2-PPV-1234567"
    assert normalize_manual_code("") is None
