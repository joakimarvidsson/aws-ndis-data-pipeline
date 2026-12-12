import csv
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.sample import SAMPLE, ingest


class SampleTests(unittest.TestCase):
    def setUp(self) -> None:
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.target = Path(folder.name) / "published.csv"
        self.input = Path(folder.name) / "input.csv"
        self.lines = SAMPLE.read_text().splitlines()

    def test_replay_reordered_duplicates(self) -> None:
        self.assertEqual(ingest(SAMPLE, self.target), 8)
        original = self.target.read_bytes()
        with self.target.open() as stream:
            self.assertEqual(list(csv.reader(stream))[1][-2:], ["127000.00", "125"])
        self.input.write_text(
            "\n".join([self.lines[0], *reversed(self.lines[1:]), self.lines[1]])
        )
        self.assertEqual(ingest(self.input, self.target), 8)
        self.assertEqual(self.target.read_bytes(), original)

    def test_invalid_snapshot_preserves_previous_publication(self) -> None:
        ingest(SAMPLE, self.target)
        original = self.target.read_bytes()
        header, first = self.lines[:2]
        for lines in (
            [],
            [header],
            ["bad", first],
            [header, first, first[:-1]],
            [header, first.replace("125", "-1")],
            [header, first.replace("127,", "1,2,")],
            [header, first.replace("2024", "2023")],
            [header, first + ",extra"],
        ):
            with self.subTest(lines=lines):
                self.input.write_text("\n".join(lines))
                with self.assertRaises(ValueError):
                    ingest(self.input, self.target)
                self.assertEqual(original, self.target.read_bytes())
