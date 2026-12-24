"""Read-only MiniCore task board (stdlib, no Host RPC)."""
import json
import os
import sqlite3
import sys
import unicodedata
from itertools import zip_longest
from pathlib import Path

STATES = (("backlog", "Backlog"), ("todo", "To do"), ("in_progress", "In progress"),
          ("review", "Review"), ("done", "Done"))
SCOPES = 12


def safe_text(value):
    # Never let task/model text emit terminal control sequences.
    return "".join(" " if unicodedata.category(c).startswith("C") else c
                   for c in str(value or ""))


def cells(c):
    return 0 if unicodedata.combining(c) else 2 if unicodedata.east_asian_width(c) in "WF" else 1


def clip(value, width):
    if width <= 0:
        return ""
    text = safe_text(value)
    size = 0
    for i, c in enumerate(text):
        advance = cells(c)
        if size + advance > width:
            while i and size >= width:
                i -= 1
                size -= cells(text[i])
            return text[:i] + "…"
        size += advance
    return text


def wrap(value, width):
    """Wrap by terminal display cells, preserving explicit paragraph breaks."""
    for text in str(value or "").splitlines() or [""]:
        text = safe_text(text)
        if not text:
            yield ""
        start = 0
        while start < len(text):
            end, size, space = start, 0, -1
            while end < len(text) and size + cells(text[end]) <= width:
                size += cells(text[end])
                if text[end].isspace():
                    space = end
                end += 1
            if end < len(text) and space > start:
                end = space
            if end == start:
                yield "…"
                start += 1
            else:
                # Already sanitized and measured in the traversal above.
                yield text[start:end].rstrip()
                start = end
            while start < len(text) and text[start].isspace():
                start += 1


class View:
    def __init__(self, db, scope):
        self.db, self.scope = db, scope or None
        self.col, self.y, self.page_start, self.rows = 0, 0, None, []
        self.reload()

    def filt(self):
        return (" WHERE scope=?", (self.scope,)) if self.scope else ("", ())

    def reload(self):
        where, args = self.filt()
        self.counts = dict(self.db.execute(
            "SELECT status,count(*) FROM tasks" + where + " GROUP BY status", args))
        self.blocked = self.db.execute(
            "SELECT count(*) FROM tasks" + where + (" AND" if where else " WHERE") +
            " blocked_reason IS NOT NULL AND blocked_reason!=''", args).fetchone()[0]
        self.total = sum(self.counts.values())
        self.committed = self.total - self.counts.get("backlog", 0)
        self.scopes = [r[0] for r in self.db.execute(
            "SELECT DISTINCT scope FROM tasks WHERE scope!='' ORDER BY scope LIMIT ?", (SCOPES,))]
        self.clamp()
        self.page_start = None

    def clamp(self):
        self.y = min(max(self.y, 0), max(0, self.counts.get(STATES[self.col][0], 0) - 1))

    def page(self, height, wide=True):
        where, args = self.filt()
        start = (self.y // height) * height
        key = (self.col, start, height, wide)
        if key != self.page_start:
            self.rows = [
                self.db.execute("SELECT id,title,blocked_reason,scope FROM tasks" + where +
                                (" AND" if where else " WHERE") +
                                " status=? ORDER BY updated_at DESC,id DESC LIMIT ? OFFSET ?",
                                args + (state, height, start if i == self.col else 0)).fetchall()
                if wide or i == self.col else []
                for i, (state, _) in enumerate(STATES)]
            self.page_start = key
        return self.rows, self.y - start

    def detail(self, task_id):
        row = self.db.execute("SELECT title,goal,acceptance,blocked_reason FROM tasks WHERE id=?",
                              (task_id,)).fetchone()
        if not row:
            return [("Task", "Missing. Press r to refresh.")]
        title, goal, criteria, block = row
        fields = [("Task", title), ("Goal", goal)]
        if block:
            fields.append(("Blocked", block))
        items = json.loads(criteria)
        fields.append(("Acceptance", "; ".join(map(str, items)) if items else "Not specified"))
        last = self.db.execute(
            "SELECT worker_profile,session_id,status FROM assignments WHERE task_id=?"
            " ORDER BY created_at DESC,id DESC LIMIT 1", (task_id,)).fetchone()
        fields.append(("Worker", f"{last[0]}  ·  {last[2]}" if last else "Unassigned"))
        if last and last[1]:
            fields.append(("Session", last[1]))
        for kind, summary, nxt, evidence in self.db.execute(
            "SELECT r.kind,r.summary,r.next_step,r.evidence FROM reports r JOIN assignments a ON a.id=r.assignment_id"
            " WHERE a.task_id=? ORDER BY r.created_at DESC,r.id DESC LIMIT 3", (task_id,)):
            fields.append(("Report · " + kind.title(), summary))
            if nxt:
                fields.append(("Next", nxt))
            if evidence:
                fields.append(("Evidence", json.dumps(json.loads(evidence), ensure_ascii=False)))
        return fields


def plain(view):
    print("Task board / " + clip(view.scope or "All projects", 100))
    print(f"Done {view.counts.get('done', 0)}/{view.committed}  ·  {view.total} tasks  ·  {view.blocked} blocked")
    rows, _ = view.page(12)
    for i, (key, name) in enumerate(STATES):
        print(f"{name} ({view.counts.get(key, 0)})")
        for _, title, block, _ in rows[i]:
            print("  " + ("! " if block else "") + clip(title, 100))


RESET = "\x1b[0;39;49m"
BOLD = RESET + "\x1b[1m"
DIM = RESET + "\x1b[2m"


def palette(c):
    """Every non-focused span explicitly resets to the terminal's default background."""
    styles = dict(accent=BOLD, muted=DIM, divider=DIM, review=BOLD,
                  done=BOLD, blocked=BOLD, selected=RESET + "\x1b[7m")
    if "NO_COLOR" in os.environ or not c.has_colors() or c.COLORS < 8:
        return styles
    if c.COLORS >= 256:
        light = os.environ.get("COLORFGBG", "").split(";")[-1] in (
            "7", "9", "10", "11", "12", "13", "14", "15", "231", "255")
        colors = ((25,60,146,130,28,124,16,153) if light else
                  (111,146,60,222,151,210,255,60))
        fg_code, bg_code = lambda n: f"38;5;{n}", lambda n: f"48;5;{n}"
    else:
        colors = (4,7,7,3,2,1,7,4)
        fg_code, bg_code = lambda n: str(30+n), lambda n: str(40+n)
    for key, fg in zip(styles, colors):
        color = RESET + f"\x1b[{fg_code(fg)}m"
        if key == "selected":
            color += f"\x1b[{bg_code(colors[-1])}m"
        elif key in ("accent", "review", "done", "blocked"):
            color += "\x1b[1m"
        elif c.COLORS < 256:
            color += "\x1b[2m"
        styles[key] = color
    return styles


def interactive(win, view, c, output=None):
    # Curses handles keyboard/resize only. Write explicit ANSI SGR rather than
    # platform-specific ncurses colour-pair output, especially for nested PTYs.
    output = output if output is not None else sys.stdout
    win.keypad(True)
    c.curs_set(0)
    if c.has_colors():
        c.use_default_colors()
    win.refresh()
    colors = palette(c)
    accent, muted, divider, mark = (colors[k] for k in ("accent","muted","divider","selected"))
    done_style, blocked_style = colors["done"], colors["blocked"]
    headings = (muted + "\x1b[1m", BOLD, accent, colors["review"], done_style)
    expanded, detail_start = False, 0
    frame = []

    def flush():
        output.write("".join(frame) + RESET)
        output.flush()
        frame.clear()

    while True:
        h, w = win.getmaxyx()
        frame.extend((RESET, "\x1b[H\x1b[2J"))

        def put(y, x, string, width=None, style=RESET, fill=False):
            if 0 <= y < h and 0 <= x < w - 1:
                room = min(w - 1 - x, width if width is not None else w)
                if room > 0:
                    content = clip(string, room)
                    if fill:
                        content += " " * (room - sum(map(cells, content)))
                    if content:
                        frame.extend((f"\x1b[{y+1};{x+1}H", style, content))

        def rule(y, x=1, width=w-2, style=divider):
            put(y, x, "─" * max(0, width), style=style)

        count, done = view.counts, view.counts.get("done", 0)
        progress = f"Done {done}/{view.committed}"
        put(0, 1, "Task board", style=accent)
        scope_width = w - 12
        if w >= 65:
            filled = round(12 * done / view.committed) if view.committed else 0
            px = w-len(progress)-16
            scope_width = px - 12
            put(0, px, "█" * filled, style=done_style)
            put(0, px+filled, "░" * (12-filled), style=divider)
            put(0, px+14, progress, style=done_style)
            totals = f"{view.total:,} tasks  ·  {view.committed:,} committed  ·  "
            put(1, 1, totals, style=muted)
            put(1, 1+len(totals), f"{view.blocked:,} blocked", style=blocked_style if view.blocked else muted)
        else:
            totals = (f"  ·  {view.total} tasks" if w >= 40 else "") + "  ·  "
            put(1, 1, progress, style=done_style)
            put(1, 1+len(progress), totals, style=muted)
            put(1, 1+len(progress)+len(totals), f"{view.blocked} blocked", style=blocked_style if view.blocked else muted)
        if w >= 30:
            put(0, 11, f" / {view.scope or 'All projects'}", scope_width, muted)

        wide = w >= 105
        sidebar = 19 if w >= 128 else 0
        card_rows = 2 if h >= 18 and w >= 35 else 1
        footer_rows = 2 if 28 <= w < 85 and h >= 10 else 1
        detail_min = 7 if h >= 18 else 3 if h >= 12 else 0
        available = max(1, h - 4 - footer_rows)
        height = max(1, (available - detail_min - bool(detail_min)) // card_rows)
        if expanded and detail_min:
            height = min(height, 2)
        n_cards = max(count.values(), default=0) if wide else count.get(STATES[view.col][0], 0)
        height = max(1, min(height, n_cards))
        pages, selected = view.page(height, wide)
        list_rows = height * card_rows
        if sidebar:
            project_names = ["All projects"] + view.scopes
            if view.scope and view.scope not in view.scopes:
                project_names.insert(1, view.scope)
            list_rows = max(list_rows, min(len(project_names), available-detail_min))
            put(2, 1, "Projects", sidebar-2, accent)
            rule(3, 1, sidebar-2)
            for j, name in enumerate(project_names[:list_rows]):
                active = (j == 0 and not view.scope) or (j != 0 and name == view.scope)
                put(4+j, 1, ("› " if active else "  ") + name, sidebar-2, mark if active else RESET, fill=active)
            for y in range(2, 4+list_rows):
                put(y, sidebar-1, "│", style=divider)
        cell = (w - sidebar) // len(STATES) if wide else w
        for i in range(len(STATES)) if wide else (view.col,):
            state, name = STATES[i]
            x = sidebar + (i*cell if wide else 0)
            right = f"{count.get(state,0):,}" if wide else f"{i+1}/{len(STATES)}  ·  {count.get(state,0):,}"
            col_style = accent if view.col == i and i < 2 else headings[i]
            if cell >= len(right)+len(name)+3:
                put(2, x+1, name, cell-len(right)-3, col_style)
                put(2, x+cell-len(right)-1, right, style=col_style)
            else:
                put(2, x+1, name, cell-2, col_style)
            rule(3, x+1, cell-2, accent if view.col==i else divider)
            if wide and i:
                for y in range(2, 4+list_rows):
                    put(y, x, "│", style=divider)
            if not pages[i]:
                put(4, x+1, "No tasks", cell-2, muted)
            for j, (_, title, block, scope) in enumerate(pages[i]):
                active = i == view.col and j == selected
                prefix = "! " if block else "› " if active else "✓ " if state=="done" else "· "
                y = 4+j*card_rows
                put(y, x+1, prefix+title, cell-2, mark if active else RESET, fill=active)
                if not active:
                    put(y, x+1, prefix, style=blocked_style if block else done_style if state=="done" else muted)
                if card_rows == 2:
                    sub = "Blocked" if block else scope
                    if block and scope and not view.scope:
                        sub += " · " + scope
                    put(y+1, x+3, sub, cell-4, blocked_style if block else muted)
        rows = pages[view.col]
        footer = h-footer_rows
        detail_y = 4+list_rows
        lines = []
        detail_rows = max(0, footer-detail_y-2)
        if detail_rows and selected < len(rows):
            state, name = STATES[view.col]
            rule(detail_y)
            # Wide panels can show the task and its delivery evidence side by side.
            split = wide
            detail_width = (w-4)//2 if split else w-3
            sections = [[],[]] if split else [[]]
            for label, value in view.detail(rows[selected][0]):
                section = int(split and label not in ("Task","Goal","Acceptance","Blocked"))
                sections[section].extend((line,label) for line in
                    wrap(f"{label}: {value}", max(1,detail_width)))
            lines = list(zip_longest(*sections))
            detail_start = min(detail_start, max(0, len(lines)-detail_rows))
            title = f"Details  /  {name}  ·  {view.y+1:,}/{count.get(state,0):,}"
            if len(lines)>detail_rows:
                title += f"  ·  Lines {detail_start+1}–{detail_start+detail_rows}/{len(lines)}"
            put(detail_y+1, 1, title, style=accent)
            for n, row in enumerate(lines[detail_start:detail_start+detail_rows]):
                y = detail_y+2+n
                if split:
                    put(y, 1+detail_width, "│", style=divider)
                for i, item in enumerate(row):
                    if item is not None:
                        line, label = item
                        x = 1+i*(detail_width+2)
                        put(y, x, line, detail_width, BOLD if label=="Task" else RESET)
                        if line.startswith(label+":") and label!="Task":
                            put(y, x, label+":", style=blocked_style if label=="Blocked" else muted)
        if footer_rows==2:
            put(footer, 1, "↑↓ Scroll details · Enter Back" if expanded else "←→ Column  ↑↓ Task  Enter Detail", style=muted)
            put(footer+1, 1, "p Project  r Refresh  F6 Back", style=muted)
        elif w >= 85:
            put(footer, 1, "↑↓ Scroll details  Enter Back  F6 Close" if expanded else
                "←→ Columns  ↑↓ Tasks  PgUp/PgDn Page  Enter Details  p Project  r Refresh  F6 Back", style=muted)
        else:
            put(footer, 1, "q / F6 Back", style=muted)
        flush()
        k = win.getch()
        if k in (ord("q"), 27, getattr(c, "KEY_F6", 270), 3):
            break
        if k in (c.KEY_LEFT, ord("h"), c.KEY_RIGHT, ord("l")):
            view.col = (view.col + (-1 if k in (c.KEY_LEFT, ord("h")) else 1)) % len(STATES)
            view.y, detail_start = 0, 0
        elif k in (c.KEY_DOWN, ord("j"), c.KEY_UP, ord("k"), c.KEY_NPAGE, c.KEY_PPAGE):
            step = {c.KEY_NPAGE:height, c.KEY_PPAGE:-height, c.KEY_UP:-1, ord("k"):-1}.get(k, 1)
            if expanded and lines:
                detail_start = min(max(0,detail_start+step), max(0,len(lines)-detail_rows))
            else:
                view.y += step
                view.clamp()
                detail_start = 0
        elif k in (10, 13, c.KEY_ENTER):
            expanded, detail_start = not expanded, 0
        elif k == ord("r"):
            view.reload()
            detail_start = 0
        elif k == ord("p") and w >= 15 and h >= 3:
            label = "Project (blank=all): " if w > 30 else "Project: "
            value = ""
            while True:
                frame.extend((f"\x1b[{h};1H", RESET, "\x1b[K"))
                room = w-len(label)-1
                tail, size = len(value), 0
                while tail and size + cells(value[tail-1]) <= room:
                    tail -= 1
                    size += cells(value[tail])
                put(h-1, 0, label + value[tail:])
                flush()
                ch = win.get_wch()
                if ch in ("\n", "\r", c.KEY_ENTER):
                    view.scope, view.y, detail_start = value.strip() or None, 0, 0
                    view.reload()
                    break
                if ch == "\x1b":
                    break
                if ch in ("\x7f", "\b", c.KEY_BACKSPACE):
                    value = value[:-1]
                elif isinstance(ch, str) and ch.isprintable() and len((value+ch).encode("utf-8")) <= 512:
                    value += ch


def run_board(db, scope=None):
    # mode=ro deliberately fails on a missing DB: opening a board never creates or migrates one.
    conn = sqlite3.connect(Path(db).expanduser().resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    try:
        view = View(conn, scope)
        if not (sys.stdin.isatty() and sys.stdout.isatty()):
            plain(view)
            return
        try:
            import curses
        except ImportError:
            plain(view)
            return
        curses.wrapper(interactive, view, curses)
    finally:
        conn.close()
