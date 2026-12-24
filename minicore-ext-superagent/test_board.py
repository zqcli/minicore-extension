"""Focused board regressions; no production writes or fake model traffic."""
import io
import json
import os
import re
import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from board import View, cells, clip, wrap, interactive, palette, RESET
from store import SCHEMA


class Screen:
    def __init__(self, rows, cols, keys, prompt=""):
        self.size = rows, cols
        self.keys = iter(keys)
        self.prompt = iter(prompt)

    def keypad(self, _): pass
    def getmaxyx(self): return self.size
    def getch(self): return next(self.keys)
    def get_wch(self): return next(self.prompt)
    def refresh(self): pass

    def render(self, view, c):
        output = io.StringIO()
        interactive(self, view, c, output)
        data = output.getvalue()
        h, w = self.size
        for y, x, text in re.findall(r"\x1b\[(\d+);(\d+)H(?:\x1b\[[\d;]*m)+([^\x1b]+)", data):
            assert 1 <= int(y) <= h and int(x) + sum(map(cells, text)) <= w
        return data


C = SimpleNamespace(has_colors=lambda: False,
                    curs_set=lambda _: None,
                    KEY_LEFT=260, KEY_RIGHT=261, KEY_UP=259, KEY_DOWN=258,
                    KEY_NPAGE=338, KEY_PPAGE=339, KEY_ENTER=343,
                    KEY_BACKSPACE=263, KEY_F6=270)


class BoardTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.executescript(SCHEMA)
        states = ["backlog"]*2 + ["todo"]*2 + ["in_progress"]*2 + ["review"] + ["done"]*2
        self.scope = "长项目名称" * 12
        for i, state in enumerate(states):
            self.db.execute(
                "INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?,?,?)",
                (str(i), f"Task {i} " + "汉字" * 20, "Goal " + "long details " * 30 + "END",
                 json.dumps(["Complete checks"]), self.scope if i == 5 else "MiniCore",
                 None, state, "Waiting approval" if i == 5 else None, i, i))
        self.db.execute("INSERT INTO assignments VALUES(?,?,?,?,?,?,?,?,?)",
                        ("a", "5", "Worker-A", "Session-A", "dispatched", "Work", None, 0, 0))
        self.report("r1", 1, "First report")

    def tearDown(self):
        self.db.close()

    def report(self, rid, n, text):
        self.db.execute("INSERT INTO reports VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (rid, "a", "Session-A", "t", rid, "progress", text, "[]", "Next test", n))

    def test_counts_filter_and_fresh_details(self):
        view = View(self.db, None)
        self.assertEqual((view.total, view.committed, view.counts["done"], view.blocked), (9, 7, 2, 1))
        self.assertIn(("Report · Progress", "First report"), view.detail("5"))
        self.report("r2", 2, "New report")
        self.assertIn(("Report · Progress", "New report"), view.detail("5"))
        view.scope = self.scope
        view.reload()
        self.assertEqual((view.total, view.committed, view.blocked), (1, 1, 1))

    def test_width_and_control_characters(self):
        s = "abcd汉字😊 e\u0301" * 18 + "\x1b[31m"
        for width in range(2, 42):
            result = clip(s, width)
            self.assertLessEqual(sum(map(cells,result)), width)
            self.assertNotIn("\x1b", result)
            for line in wrap(s, width):
                self.assertLessEqual(sum(map(cells,line)), width)
                self.assertNotIn("\x1b", line)
        self.assertTrue(clip(s, 10).endswith("…"))
        long = "中文测试" * 150 + "Last"
        self.assertEqual("".join(wrap(long, 17)), long)

    def test_layout_and_unicode_project_filter(self):
        for rows, cols in ((30, 148), (36, 48), (6, 14)):
            with self.subTest(cols=cols):
                view = View(self.db, None)
                win = Screen(rows, cols, [ord("l"),ord("l"),13,ord("j"),ord("q")])
                frames = win.render(view, C)
                self.assertIn("Task board", frames)
                if cols >= 48:
                    self.assertIn("Done 2/7", frames)
                    self.assertIn("In progress", frames)
                if cols >= 128:
                    self.assertIn("Projects", frames)
                    self.assertIn("Acceptance: Complete checks", frames)
                    self.assertIn("Worker: Worker-A", frames)
                    self.assertIn("Report · Progress: First report", frames)
        view = View(self.db, None)
        win = Screen(30, 36, [ord("p"),ord("q")], self.scope+"\r")
        win.render(view,C)
        self.assertEqual(view.scope,self.scope)
        self.assertEqual(view.total,1)

    def test_palette_color_levels(self):
        c = SimpleNamespace(COLORS=256, has_colors=lambda: True)
        with patch.dict(os.environ, {}, clear=True):
            dark = palette(c)
            self.assertIn("\x1b[38;5;111m", dark["accent"])
            self.assertIn("\x1b[38;5;151m", dark["done"])
            self.assertIn("\x1b[48;5;60m", dark["selected"])
        with patch.dict(os.environ, {"COLORFGBG":"0;15"}, clear=True):
            light = palette(c)
            self.assertIn("\x1b[38;5;25m", light["accent"])
            self.assertIn("\x1b[48;5;153m", light["selected"])
        with patch.dict(os.environ, {}, clear=True):
            c.COLORS=8
            low = palette(c)
            self.assertIn("\x1b[34m", low["accent"])
            self.assertIn("\x1b[44m", low["selected"])
        with patch.dict(os.environ, {"NO_COLOR":""}, clear=True):
            plain = palette(c)
            self.assertEqual(plain["selected"], RESET + "\x1b[7m")
        for styles in (dark, light, low, plain):
            for name, sgr in styles.items():
                self.assertTrue(sgr.startswith(RESET))
                if name != "selected":
                    self.assertNotRegex(sgr, r"\x1b\[(?:4[0-7]|48;[^m]*)m")


if __name__ == "__main__":
    unittest.main()
