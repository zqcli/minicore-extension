"""Focused board regressions; no production writes or fake model traffic."""
import io
import json
import os
import re
import sqlite3
import sys
import ctypes
import unittest
from types import SimpleNamespace
from unittest.mock import patch, Mock

from board import Projects, View, cells, clip, wrap, interactive, palette, RESET, WindowsInput, windows_console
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
        win = Screen(30, 36, [ord("p"),ord("/"),13,ord("q")], self.scope+"\r")
        win.render(view,C)
        self.assertEqual(view.scope,self.scope)
        self.assertEqual(view.total,1)

    def test_mixed_cjk_wrap_uses_available_cells(self):
        value = "Version " + "端内验收与下一版功能选型" * 12 + " 0.4.1"
        lines = list(wrap(value, 40))
        self.assertGreater(sum(map(cells, lines[0])), 30)
        self.assertIn("端内验收", lines[0])
        self.assertTrue(all(sum(map(cells, line)) <= 40 for line in lines))
        self.assertEqual("".join("".join(lines).split()), "".join(value.split()))
        self.assertEqual(cells("\ufe0f"), 0)

    def test_windows_native_keys_cjk_filter_and_default_background(self):
        # Simulated console input records; no Windows API is available on Linux.
        # The same native-key adapter and ANSI renderer run on Windows.
        keys = iter("\xe0M\xe0M\r\xe0Pp/" + self.scope + "\r\r\x00@")
        keyboard = SimpleNamespace(kbhit=lambda: True, getwch=lambda: next(keys))
        terminal = WindowsInput(keyboard, lambda: os.terminal_size((148, 30)))
        output = io.StringIO()
        view = View(self.db, None)
        with patch.dict(os.environ, {}, clear=True):
            interactive(terminal, view, terminal, output, ascii_chrome=True)
        data = output.getvalue()
        self.assertIn("In progress", data)
        self.assertIn("First report", data)
        self.assertIn("Project filter:", data)
        self.assertEqual(view.scope, self.scope)
        self.assertEqual(view.total, 1)
        self.assertNotIn("─", data)
        self.assertNotIn("│", data)
        self.assertIn(RESET, data)
        self.assertIn("\x1b[48;5;60m", data)
        sizes = iter([os.terminal_size((148,30)), os.terminal_size((48,24))])
        terminal = WindowsInput(SimpleNamespace(kbhit=lambda: False), lambda: next(sizes))
        self.assertEqual(terminal.get_wch(), terminal.KEY_RESIZE)

    def test_windows_console_modes_restore_on_error(self):
        # Win32 boundary is mocked on Linux; this checks flags, restoration,
        # alternate-screen lifetime, and that Windows never imports curses.
        class Stream(io.StringIO):
            def __init__(self, fd): super().__init__(); self.fd = fd
            def fileno(self): return self.fd
        stdin, stdout = Stream(0), Stream(1)
        keyboard = SimpleNamespace(get_osfhandle=lambda fd: fd + 100)
        modes = {100: 0x0247, 101: 0x0003}
        original = dict(modes)
        def get_mode(handle, pointer):
            pointer._obj.value = modes[handle]
            return 1
        def set_mode(handle, mode):
            modes[handle] = mode
            return 1
        kernel = SimpleNamespace(GetConsoleMode=Mock(side_effect=get_mode), SetConsoleMode=Mock(side_effect=set_mode))
        with patch.dict(sys.modules, {"msvcrt":keyboard}), patch.object(ctypes, "WinDLL", return_value=kernel, create=True), patch.object(sys,"stdin", stdin), patch.object(sys,"stdout", stdout):
            with self.assertRaisesRegex(RuntimeError, "fixture"):
                with windows_console():
                    self.assertEqual(modes, {100: 0x0081, 101: 0x0007})
                    raise RuntimeError("fixture")
        self.assertEqual(modes, original)
        self.assertTrue(stdout.getvalue().startswith("\x1b[?1049h\x1b[?25l\x1b[?7l"))
        self.assertTrue(stdout.getvalue().endswith(RESET + "\x1b[?7h\x1b[?25h\x1b[?1049l"))

    def test_resize_after_concurrent_insert_preserves_task_and_scope(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"board.sqlite3"
            writer=sqlite3.connect(path)
            writer.executescript(SCHEMA)
            def task(i, scope, n, status="todo"):
                writer.execute("INSERT INTO tasks(id,title,goal,acceptance,scope,status,created_at,updated_at) VALUES(?,?,?,'[]',?,?,?,?)",
                               (i,"Identical title","Goal",scope,status,n,n))
                writer.commit()
            task("A","Zulu",1)
            task("X","Alpha",0)
            reader=sqlite3.connect(path)
            try:
                view=View(reader,None)
                rows,y=view.page(2,False)
                self.assertEqual(rows[1][y][0],"A")
                picker=Projects(reader,"Zulu")
                self.assertEqual(picker.selected(3),"Zulu")
                task("B","Aardvark",3)
                # No explicit r: a change of viewport also re-anchors selection.
                rows,y=view.page(3,True)
                self.assertEqual(rows[view.col][y][0],"A")
                self.assertEqual(picker.selected(2),"Zulu")
                task("C","Aaron",4)
                # External commit, then paging relative to the same selected ID.
                self.assertTrue(view.sync())
                self.assertEqual(view.y,2)
                picker.sync()
                self.assertEqual(picker.selected(2),"Zulu")
                view.y+=1
                rows,y=view.page(2,False)
                self.assertEqual(rows[view.col][y][0],"X")
                writer.execute("UPDATE tasks SET status='done',updated_at=9 WHERE id='X'")
                writer.commit()
                self.assertTrue(view.sync())
                rows,y=view.page(2,False)
                self.assertEqual((view.col,rows[4][y][0]),(4,"X"))
                writer.execute("DELETE FROM tasks WHERE id='X'")
                writer.commit()
                self.assertFalse(view.sync())
                self.assertIn(("Task","Missing. Press r to refresh."),view.detail("X"))
            finally:
                reader.close()
                writer.close()

    def test_literal_search_scope_restore_and_column_memory(self):
        view=View(self.db,None)
        view.col=1
        view.y=1
        rows,y=view.page(2,False)
        task_id=rows[1][y][0]
        view.col=4
        view.page(2,False)
        view.col=1
        rows,y=view.page(2,False)
        self.assertEqual(rows[1][y][0],task_id)
        view.set_scope(self.scope)
        self.assertEqual((view.total,view.col),(1,2))
        view.page(2,False)
        view.set_scope(None)
        rows,y=view.page(2,False)
        self.assertEqual(rows[1][y][0],task_id)
        view.filter_tasks("goal")
        self.assertEqual(view.total,9)
        view.filter_tasks("Task 8")
        self.assertEqual((view.total,view.col),(1,4))
        view.filter_tasks("%_")
        self.assertEqual(view.total,0)
        view.filter_tasks("")
        self.assertEqual(view.total,9)
        picker=Projects(self.db,None)
        picker.query="minicore"
        picker.reload()
        self.assertEqual((picker.total,picker.selected(3)),(1,"MiniCore"))
        picker.query="长项目"
        picker.reload()
        self.assertEqual(picker.selected(1),self.scope)
        picker.query="%_"
        picker.reload()
        self.assertEqual((picker.total,picker.selected(1)),(0,None))

    def test_case_distinct_scopes_and_literal_all_projects(self):
        for i,scope in enumerate(("All projects","ALPHA","alpha")):
            self.db.execute("INSERT INTO tasks(id,title,goal,acceptance,scope,status,created_at,updated_at) VALUES(?,?,?,'[]',?,'todo',?,?)",
                            ("extra"+str(i),"Equal title","Goal",scope,i,i))
        picker=Projects(self.db,None)
        self.assertIsNone(picker.selected(2))
        picker.query="all projects"
        picker.reload()
        self.assertEqual(picker.selected(2),"All projects")
        scoped=View(self.db,picker.selected(2))
        self.assertEqual(scoped.total,1)
        picker.query="alpha"
        picker.reload()
        self.assertEqual(picker.total,2)
        self.assertEqual(picker.selected(2),"ALPHA")
        picker.y=2
        self.assertEqual(picker.selected(2),"alpha")

    def test_projects_search_enter_back_and_task_filter(self):
        view=View(self.db,None)
        # Search specific project via /, Enter to open it; search for missing task,
        # Escape clears the filter; p reopens chooser, Escape returns; q exits.
        win=Screen(30,48,[ord("p"),ord("/"),13,ord("/"),27,ord("p"),27,ord("q")],
                   self.scope+"\r%_\r")
        data=win.render(view,C)
        self.assertIn("Filter:",data)
        self.assertIn("No matches",data)
        self.assertIn("counts filtered",data)
        self.assertEqual((view.scope,view.query,view.total),(self.scope,"",1))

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
