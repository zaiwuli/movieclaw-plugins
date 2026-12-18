import unittest
import xml.etree.ElementTree as ET
from metatube_core import exact_candidates, extract_number, make_nfo, sidecar_paths, validate_target


class CoreTests(unittest.TestCase):
    def test_numbers(self):
        self.assertEqual(extract_number("DVMM-075-破解.mp4"), "DVMM-075")
        self.assertEqual(extract_number("FC2-PPV-1234567.mp4"), "FC2-PPV-1234567")
        self.assertEqual(extract_number("holiday.mp4"), "")

    def test_exact_only(self):
        rows = [{"number": "ABC-123", "provider": "A", "id": "1"},
                {"number": "ABC-1234", "provider": "A", "id": "2"}]
        self.assertEqual(len(exact_candidates(rows, "abc_123")), 1)
        self.assertEqual(exact_candidates(rows, ""), [])

    def test_escape_and_missing_fields(self):
        root = ET.fromstring(make_nfo({"title": "A&B <test>", "number": "ABC-123", "provider": "A", "id": "1"}))
        self.assertEqual(root.findtext("title"), "A&B <test>")
        self.assertIsNone(root.find("plot"))
        self.assertIsNone(root.find("tmdbid"))
        with self.assertRaises(ValueError):
            make_nfo({})

    def test_metadata(self):
        root = ET.fromstring(make_nfo({
            "title": "Title", "release_date": "2024-02-03T00:00:00Z",
            "actors": ["Name", {"name": "Other"}], "genres": ["G"], "runtime": 100,
            "maker": "Studio", "series": "Series",
        }))
        self.assertEqual(root.findtext("year"), "2024")
        self.assertEqual(root.findtext("set/name"), "Series")
        self.assertEqual(len(root.findall("actor")), 2)

    def test_cloud_paths(self):
        video = "/root/.movieclaw-cloud/1/test/ABC-123.mp4"
        paths = sidecar_paths(video)
        self.assertEqual(paths["nfo"], "/root/.movieclaw-cloud/1/test/ABC-123.nfo")
        library = {"id": 19, "kind": "video", "source": "local", "root_paths": ["/root"]}
        file = {"id": 1, "file_path": video, "state": "in_place", "cloud": {"local": False, "state": "verified"}}
        detail = {"kind": "video", "source": "local", "files": [file]}
        self.assertIs(validate_target(library, detail, 1), file)
        for invalid in ["/outside/a.mp4", "/root/../outside/a.mp4", "/rooted/a.mp4"]:
            file["file_path"] = invalid
            with self.assertRaises(ValueError):
                validate_target(library, detail, 1)
        library["id"] = 1
        file["file_path"] = video
        self.assertIs(validate_target(library, detail, 1), file)
        library["source"] = "tmdb"
        with self.assertRaises(ValueError):
            validate_target(library, detail, 1)
