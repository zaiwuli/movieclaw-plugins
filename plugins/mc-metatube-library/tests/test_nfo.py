"""MDCx/JavSP NFO 读取与 MovieClaw 原生 video 库标准 NFO 写出对齐测试。"""

from __future__ import annotations

import xml.etree.ElementTree as ET

from mc_metatube_library.nfo import parse_nfo, render_nfo

MDCX_SAMPLE_NFO = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<movie>
  <title>SSIS-001 测试中文标题</title>
  <originaltitle>SSIS-001 原版标题</originaltitle>
  <sorttitle>SSIS-001</sorttitle>
  <num>SSIS-001</num>
  <plot>这是一段来自旧 MDCx 的剧情简介。</plot>
  <premiered>2024-03-15</premiered>
  <year>2024</year>
  <runtime>125</runtime>
  <ratings>
    <rating name="javdb" max="10" default="true">
      <value>8.6</value>
    </rating>
  </ratings>
  <studio>S1 NO.1 STYLE</studio>
  <director>岚山みちる</director>
  <set>
    <name>S1 豪华系列</name>
  </set>
  <genre>单体作品</genre>
  <tag>高画质</tag>
  <actor>
    <name>三上悠亚</name>
    <role>主演</role>
    <thumb>https://pics.dmm.co.jp/actor/mikami.jpg</thumb>
  </actor>
  <actor>
    <name>无效本地头像演员</name>
    <thumb>/local/bad.jpg</thumb>
  </actor>
</movie>
"""


def test_parse_mdcx_nfo() -> None:
    parsed = parse_nfo(MDCX_SAMPLE_NFO)
    assert parsed is not None
    assert parsed["code"] == "SSIS-001"
    assert parsed["title"] == "SSIS-001 测试中文标题"
    assert parsed["plot"] == "这是一段来自旧 MDCx 的剧情简介。"
    assert parsed["release_date"] == "2024-03-15"
    assert parsed["year"] == 2024
    assert parsed["runtime_min"] == 125
    assert parsed["rating"] == 8.6
    assert parsed["studio"] == "S1 NO.1 STYLE"
    assert parsed["director"] == "岚山みちる"
    assert parsed["series"] == "S1 豪华系列"
    assert parsed["genres"] == ["单体作品", "高画质"]
    assert len(parsed["actors"]) == 2
    assert parsed["actors"][0]["name"] == "三上悠亚"
    assert parsed["actors"][0]["thumb"] == "https://pics.dmm.co.jp/actor/mikami.jpg"
    assert parsed["actors"][1]["thumb"] is None


def test_render_nfo_movieclaw_compatible_roundtrip() -> None:
    work = {
        "code": "SSIS-001",
        "title": "精选作品 & 特别版",
        "orig_title": "Original Title",
        "plot": "完整剧情介绍",
        "release_date": "2024-06-01",
        "year": 2024,
        "runtime_min": 130,
        "rating": 9.2,
        "studio": "S1",
        "maker": "S1",
        "director": "导演甲",
        "series": "精选系列",
        "genres": ["单体作品", "中文字幕"],
        "actors": [
            {"name": "河北彩伽", "role": "主演", "thumb": "https://pics.dmm.co.jp/a.jpg"},
        ],
    }
    xml_text = render_nfo(work, part_index=2)
    root = ET.fromstring(xml_text)
    assert root.tag == "movie"
    assert root.findtext("title") == "SSIS-001 精选作品 & 特别版 [CD2]"
    assert root.findtext("num") == "SSIS-001"
    assert root.findtext("premiered") == "2024-06-01"
    assert root.findtext("year") == "2024"
    assert root.findtext("runtime") == "130"
    assert root.findtext("./set/name") == "精选系列"
    assert root.findtext("./actor/name") == "河北彩伽"
    assert root.findtext("./actor/thumb") == "https://pics.dmm.co.jp/a.jpg"

    roundtrip = parse_nfo(xml_text)
    assert roundtrip is not None
    assert roundtrip["code"] == "SSIS-001"
    assert roundtrip["series"] == "精选系列"
    assert roundtrip["actors"][0]["name"] == "河北彩伽"
