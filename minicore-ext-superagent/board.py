"""Read-only MiniCore task board (stdlib, no Host RPC)."""
import json
import os
import sqlite3
import sys
import unicodedata
from contextlib import contextmanager
from itertools import zip_longest
from pathlib import Path

STATES = (("backlog", "Backlog"), ("todo", "To do"), ("in_progress", "In progress"),
          ("review", "Review"), ("done", "Done"))
SCOPES = 12


def project_label(scope):
    if scope is None:
        return "All projects"
    return scope+" (project)" if scope=="All projects" else scope


def safe_text(value):
    # Never let task/model text emit terminal control sequences.
    return "".join(" " if unicodedata.category(c).startswith("C") else c
                   for c in str(value or ""))


def cells(c):
    return 0 if unicodedata.category(c) in ("Mn", "Me") else 2 if unicodedata.east_asian_width(c) in "WF" else 1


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
            end, size, boundary = start, 0, -1
            while end < len(text) and size + cells(text[end]) <= width:
                # Break naturally between full-width characters, not back at
                # a distant ASCII space preceding a long Chinese phrase.
                if end > start and cells(text[end]) and (
                    text[end-1].isspace() or cells(text[end-1]) == 2 or cells(text[end]) == 2
                ):
                    boundary = end
                size += cells(text[end])
                end += 1
            if end < len(text) and boundary > start:
                end = boundary
            if end == start:
                yield "…"
                start += 1
            else:
                # Already sanitized and measured in the traversal above.
                yield text[start:end].rstrip()
                start = end
            while start < len(text) and text[start].isspace():
                start += 1


class Projects:
    """Windowed projection of task scopes. None is the independent All entry."""
    def __init__(self, db, selected):
        self.db, self.query = db, ""
        self.reload(selected)

    def filt(self):
        return (" WHERE instr(lower(scope),lower(?))>0", (self.query,)) if self.query else ("", ())

    def reload(self, selected=None):
        self.version=self.db.execute("PRAGMA data_version").fetchone()[0]
        where, args = self.filt()
        self.total = self.db.execute("SELECT count(DISTINCT scope) FROM tasks" + where, args).fetchone()[0]
        self.y = 0
        if selected is not None and self.db.execute(
            "SELECT 1 FROM tasks" + where + (" AND " if where else " WHERE ") + "scope=? LIMIT 1",
            args + (selected,)).fetchone():
            self.y = 1 + self.db.execute(
                "SELECT count(DISTINCT scope) FROM tasks" + where + (" AND " if where else " WHERE ") + "scope<?",
                args + (selected,)).fetchone()[0]
        elif self.query and self.total:
            self.y = 1
        self.cache = None
        self.name=selected

    def sync(self):
        if self.db.execute("PRAGMA data_version").fetchone()[0]!=self.version:
            self.reload(self.name)

    def page(self, height):
        if self.cache is not None and self.cache[1]!=height:
            self.reload(self.name)
        self.y = min(max(0, self.y), self.total)
        start = max(0, self.y-1)//height*height
        key = start, height
        if key != self.cache:
            where, args = self.filt()
            self.rows = self.db.execute("SELECT scope,count(*) FROM tasks" + where +
                " GROUP BY scope ORDER BY scope LIMIT ? OFFSET ?", args + (height,start)).fetchall()
            self.cache = key
        self.name=self.rows[self.y-start-1][0] if self.y and self.y-start-1<len(self.rows) else None
        return self.rows, start

    def selected(self, height):
        rows, start = self.page(height)
        return rows[self.y-start-1][0] if self.y and self.y-start-1 < len(rows) else None


class View:
    def __init__(self, db, scope):
        self.db, self.scope = db, scope
        self.col, self.query, self.nav = 0, "", {}
        self.ys, self.ids = [0]*len(STATES), [None]*len(STATES)
        self.layout = None
        self.reload()
        self.first_populated()

    @property
    def y(self):
        return self.ys[self.col]

    @y.setter
    def y(self, value):
        if value!=self.ys[self.col]:
            self.ids[self.col]=None
        self.ys[self.col]=value

    def filt(self, conditions=()):
        parts, args = list(conditions), []
        if self.scope is not None:
            parts.append("scope=?")
            args.append(self.scope)
        if self.query:
            parts.append("("+" OR ".join("instr(lower("+k+"),lower(?))>0" for k in ("id","title","goal","scope"))+")")
            args.extend([self.query]*4)
        return (" WHERE "+" AND ".join(parts) if parts else "", tuple(args))

    def reload(self):
        self.version=self.db.execute("PRAGMA data_version").fetchone()[0]
        selected = self.ids[self.col]
        where, args = self.filt()
        stats = self.db.execute("SELECT status,count(*),sum(blocked_reason IS NOT NULL AND blocked_reason!='')"
                                " FROM tasks"+where+" GROUP BY status",args).fetchall()
        self.counts = {status:n for status,n,_ in stats}
        self.blocked = sum(blocked for _,_,blocked in stats)
        self.total = sum(self.counts.values())
        self.committed = self.total - self.counts.get("backlog",0)
        self.scopes = [r[0] for r in self.db.execute(
            "SELECT scope FROM tasks GROUP BY scope ORDER BY scope LIMIT ?", (SCOPES+1,))]
        self.pages = {}
        old_ids, self.ids = self.ids, [None]*len(STATES)
        for task_id in old_ids:
            if task_id is None:
                continue
            row = self.db.execute("SELECT status,updated_at FROM tasks"+where+
                (" AND " if where else " WHERE ")+"id=?", args+(task_id,)).fetchone()
            if not row:
                continue
            status, updated = row
            i = next(i for i,(st,_) in enumerate(STATES) if st==status)
            # Selected task wins over the remembered card in its destination column.
            if selected is not None and self.ids[i] == selected and task_id != selected:
                continue
            clause, params = self.filt(("status=?", "(updated_at,id)>(?,?)"))
            self.ys[i] = self.db.execute("SELECT count(*) FROM tasks"+clause, (status,updated,task_id)+params).fetchone()[0]
            self.ids[i] = task_id
            if task_id == selected:
                self.col = i
        for i,(state,_) in enumerate(STATES):
            self.ys[i] = min(max(self.ys[i],0),max(self.counts.get(state,0)-1,0))
        return selected is None or selected in self.ids

    def sync(self):
        if self.db.execute("PRAGMA data_version").fetchone()[0]!=self.version:
            return self.reload()
        return True

    def clamp(self):
        self.y = min(max(self.y, 0), max(0, self.counts.get(STATES[self.col][0], 0)-1))

    def first_populated(self):
        if not self.counts.get(STATES[self.col][0],0):
            self.col=next((i for i,(state,_) in enumerate(STATES) if self.counts.get(state,0)),self.col)

    def set_scope(self, scope):
        if scope == self.scope:
            self.reload()
            return
        self.nav[self.scope] = self.col,self.query,self.ys[:],self.ids[:]
        self.scope = scope
        self.col,self.query,self.ys,self.ids = self.nav.get(scope,(0,"",[0]*len(STATES),[None]*len(STATES)))
        self.reload()
        self.first_populated()

    def filter_tasks(self, query):
        self.query = query.strip()
        self.reload()
        self.first_populated()

    def page(self, height, wide=True):
        layout=height,wide
        if self.pages and self.layout!=layout:
            self.reload()
        self.layout=layout
        rows = [[] for _ in STATES]
        for i,(state,_) in enumerate(STATES):
            if not wide and i != self.col:
                continue
            start = self.ys[i]//height*height
            key = height,start
            if i not in self.pages or self.pages[i][0]!=key:
                where,args = self.filt(("status=?",))
                page = self.db.execute("SELECT id,title,blocked_reason,scope FROM tasks"+where+
                    " ORDER BY updated_at DESC,id DESC LIMIT ? OFFSET ?", (state,)+args+(height,start)).fetchall()
                self.pages[i] = key,page
            rows[i] = self.pages[i][1]
        selected = self.y%height
        self.ids[self.col] = rows[self.col][selected][0] if selected<len(rows[self.col]) else None
        return rows,selected

    def detail(self, task_id):
        row = self.db.execute("SELECT title,goal,acceptance,blocked_reason FROM tasks WHERE id=?",
                              (task_id,)).fetchone()
        if not row:
            return [("Task", "Missing. Press r to refresh.")]
        title, goal, criteria, block = row
        fields = [("Task", title), ("ID", task_id), ("Goal", goal)]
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
    print("Task board / " + clip(project_label(view.scope), 100))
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


def move(k, y, height, last, c):
    if k == getattr(c,"KEY_HOME",262):
        return 0
    if k == getattr(c,"KEY_END",360):
        return last
    step = {c.KEY_UP:-1,ord("k"):-1,c.KEY_DOWN:1,ord("j"):1,c.KEY_PPAGE:-height,c.KEY_NPAGE:height}.get(k)
    return min(max(0,y+step),last) if step is not None else None


def interactive(win, view, c, output=None, ascii_chrome=False, embedded=False):
    # One ANSI renderer for both native input backends. Windows' ConPTY
    # may treat ambiguous-width box drawing as wide, so keep its chrome ASCII.
    output = output if output is not None else sys.stdout
    horizontal, vertical = ("-", "|") if ascii_chrome else ("─", "│")
    full, empty = ("#", ".") if ascii_chrome else ("█", "░")
    dot, arrow, checked = (".", ">", "+") if ascii_chrome else ("·", "›", "✓")
    colors = palette(c)
    accent, muted, divider, mark = (colors[k] for k in ("accent","muted","divider","selected"))
    done_style, blocked_style = colors["done"], colors["blocked"]
    headings = (muted + "\x1b[1m", BOLD, accent, colors["review"], done_style)
    expanded, detail_start = False, 0
    picker, notice, detail_id = None, "", None
    frame = []
    close_key = getattr(c,"KEY_F6",270)
    exit_keys = (close_key,3) + ((getattr(c,"KEY_F2",266),2) if embedded else ())
    close_hint = "F2/q Chat" if embedded else "F6 Back"
    quit_search = object()

    def flush():
        output.write("".join(frame) + RESET)
        output.flush()
        frame.clear()

    def prompt(label, value):
        while True:
            h,w = win.getmaxyx()
            room,tail,size = max(0,w-len(label)-1),len(value),0
            while tail and size+cells(value[tail-1])<=room:
                tail-=1
                size+=cells(value[tail])
            frame.extend((f"\x1b[{h};1H",RESET,"\x1b[K",clip(label+value[tail:],max(0,w-1))))
            flush()
            ch=win.get_wch()
            if ch in ("\n","\r",c.KEY_ENTER):
                return value.strip()
            if ch=="\x1b":
                return None
            if ch in exit_keys or ch=="\x03" or (embedded and ch=="\x02"):
                return quit_search
            if ch in ("\x7f","\b",c.KEY_BACKSPACE):
                value=value[:-1]
            elif isinstance(ch,str) and ch.isprintable() and len((value+ch).encode("utf-8"))<=512:
                value+=ch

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
            put(y, x, horizontal * max(0, width), style=style)

        if picker is not None:
            # A focused, bounded project browser reads only the current page.
            span=min(100,max(1,w-2))
            left=max(1,(w-span)//2)
            footer_rows=2 if span<80 else 1
            preview_rows = 2 if h>=15 else 0
            height=max(1,h-6-footer_rows-preview_rows)
            rows,start=picker.page(height)
            put(0,left,"Projects",style=accent)
            total=f"{picker.total:,} projects"
            put(0,left+max(9,span-len(total)),total,style=muted)
            put(1,left,"Filter: "+picker.query if picker.query else "/ Search project names",span,accent if picker.query else muted)
            rule(2,left,span)
            put(3,left,(arrow+" " if picker.y==0 else "  ")+"All projects",span,
                mark if picker.y==0 else RESET,fill=picker.y==0)
            if not rows:
                put(4,left,"No matching projects" if picker.query else "No projects yet",span,muted)
            for j,(scope,total) in enumerate(rows,start+1):
                active=j==picker.y
                y=4+j-start-1
                right=f"{total:,}"
                put(y,left,(arrow+" " if active else "  ")+project_label(scope),max(1,span-len(right)-1),mark if active else RESET,fill=active)
                put(y,left+span-len(right),right,style=mark if active else muted)
            if h>=7:
                rule(h-footer_rows-2-preview_rows,left,span)
                if preview_rows:
                    for n,line in enumerate(wrap(project_label(picker.name),span)):
                        if n==preview_rows:break
                        put(h-footer_rows-1-preview_rows+n,left,line,span,accent)
                put(h-footer_rows-1,left,f"{start+1 if rows else 0}-{start+len(rows)} / {picker.total:,}  {dot}  Enter Open",span,muted)
            put(h-footer_rows,left,"↑↓ Select  PgUp/Dn Page  Home/End  / Search  Enter Open  r Refresh  Esc Back" if footer_rows==1 else "↑↓ Select  Enter Open  / Search",span,muted)
            if footer_rows==2:
                put(h-1,left,"PgUp/Dn Page  Home/End  r  Esc Back",span,muted)
            flush()
            k=win.getch()
            if k in exit_keys:
                break
            previous=picker.name
            picker.sync()
            if k in (ord("q"),ord("p"),27):
                picker=None
                if not view.sync():
                    expanded=False
                    notice="Selected task no longer matches; select another."
            elif k in (10,13,c.KEY_ENTER):
                # Open only the selected scope shown in the frame; if deleted,
                # redraw first rather than silently opening an adjacent project.
                scope=picker.selected(height)
                if scope!=previous:
                    continue
                view.set_scope(scope)
                picker=None
                expanded,detail_start,notice=False,0,""
            elif k==ord("/"):
                value=prompt("Project filter: ", "")
                if value is quit_search:break
                if value is not None:
                    picker.query=value
                    picker.reload()
            elif k==ord("r"):
                picker.reload(picker.selected(height))
            else:
                target=move(k,picker.y,height,picker.total,c)
                if target is not None:
                    picker.y=target
            continue

        count, done = view.counts, view.counts.get("done", 0)
        progress = f"Done {done}/{view.committed}"
        list_top = 2+bool(view.query or notice)
        put(0, 1, "Task board", style=accent)
        scope_width = w - 12
        if w >= 65:
            filled = round(12 * done / view.committed) if view.committed else 0
            px = w-len(progress)-16
            scope_width = px - 12
            put(0, px, full * filled, style=done_style)
            put(0, px+filled, empty * (12-filled), style=divider)
            put(0, px+14, progress, style=done_style)
            totals = f"{view.total:,} tasks  {dot}  {view.committed:,} committed  {dot}  "
            put(1, 1, totals, style=muted)
            put(1, 1+len(totals), f"{view.blocked:,} blocked", style=blocked_style if view.blocked else muted)
        else:
            totals = (f"  {dot}  {view.total} tasks" if w >= 40 else "") + f"  {dot}  "
            put(1, 1, progress, style=done_style)
            put(1, 1+len(progress), totals, style=muted)
            put(1, 1+len(progress)+len(totals), f"{view.blocked} blocked", style=blocked_style if view.blocked else muted)
        if w >= 30:
            put(0,11,f" / {project_label(view.scope)}",scope_width,muted)
        if view.query or notice:
            put(2,1,notice or f"Matches: {view.query}  {dot}  counts filtered",style=accent if view.query else blocked_style)

        wide = w >= 105
        sidebar = 19 if w >= 128 else 0
        card_rows = 2 if h >= 18 and w >= 35 else 1
        footer_rows=3 if 35<=w<70 and h>=18 else 2 if 28<=w<120 and h>=10 else 1
        detail_min = 7 if h >= 18 else 3 if h >= 12 else 0
        available = max(1, h-list_top-2-footer_rows)
        height = max(1, (available - detail_min - bool(detail_min)) // card_rows)
        if expanded and detail_min:
            height = min(height, 2)
        n_cards = max(count.values(), default=0) if wide else count.get(STATES[view.col][0], 0)
        height = max(1, min(height, n_cards))
        pages, selected = view.page(height, wide)
        list_rows = height * card_rows
        if sidebar:
            scopes = view.scopes[:SCOPES]
            if view.scope is not None and view.scope not in scopes:
                scopes.insert(0,view.scope)
            projects = [(None,"All projects")]+[(name,project_label(name)) for name in scopes]
            list_rows = max(list_rows, min(len(projects), max(1,available-detail_min)))
            put(list_top,1,"Projects [p]",sidebar-2,accent)
            rule(list_top+1,1,sidebar-2)
            for j,(scope,name) in enumerate(projects[:list_rows]):
                active=scope==view.scope
                put(list_top+2+j,1,(arrow+" " if active else "  ")+name,sidebar-2,mark if active else RESET,fill=active)
            for y in range(list_top,list_top+2+list_rows):
                put(y,sidebar-1,vertical,style=divider)
        cell = (w - sidebar) // len(STATES) if wide else w
        for i in range(len(STATES)) if wide else (view.col,):
            state, name = STATES[i]
            x = sidebar + (i*cell if wide else 0)
            right = f"{count.get(state,0):,}" if wide else f"{i+1}/{len(STATES)}  {dot}  {count.get(state,0):,}"
            col_style = accent if view.col == i and i < 2 else headings[i]
            if cell >= len(right)+len(name)+3:
                put(list_top, x+1, name, cell-len(right)-3, col_style)
                put(list_top, x+cell-len(right)-1, right, style=col_style)
            else:
                put(list_top, x+1, name, cell-2, col_style)
            rule(list_top+1, x+1, cell-2, accent if view.col==i else divider)
            if wide and i:
                for y in range(list_top, list_top+2+list_rows):
                    put(y, x, vertical, style=divider)
            if not pages[i]:
                put(list_top+2, x+1, "No matches" if view.query else "No tasks", cell-2, muted)
            for j, (task_id, title, block, scope) in enumerate(pages[i]):
                active = i == view.col and j == selected
                prefix = ("!" if block else arrow if active else checked if state=="done" else dot) + " "
                y = list_top+2+j*card_rows
                put(y, x+1, prefix+title, cell-2, mark if active else RESET, fill=active)
                if not active:
                    put(y, x+1, prefix, style=blocked_style if block else done_style if state=="done" else muted)
                if card_rows == 2:
                    tag = task_id[:8]
                    sub = (("Blocked "+dot+" ") if block else "") + scope
                    put(y+1,x+3,sub,max(1,cell-5-len(tag)),blocked_style if block else muted)
                    if cell>len(tag)+8:
                        put(y+1,x+cell-len(tag)-2,tag,style=muted)
        rows = pages[view.col]
        footer = h-footer_rows
        detail_y = list_top+2+list_rows
        lines = []
        detail_rows = max(0, footer-detail_y-2)
        if detail_rows and (selected < len(rows) or expanded):
            state, name = STATES[view.col]
            rule(detail_y)
            # Wide panels can show the task and its delivery evidence side by side.
            split = wide
            detail_width = (w-4)//2 if split else w-3
            sections = [[],[]] if split else [[]]
            for label, value in view.detail(detail_id if expanded else rows[selected][0]):
                section = int(split and label not in ("Task","ID","Goal","Acceptance","Blocked"))
                sections[section].extend((line,label) for line in
                    wrap(f"{label}: {value}", max(1,detail_width)))
            lines = list(zip_longest(*sections))
            detail_start = min(detail_start, max(0, len(lines)-detail_rows))
            title = f"Details  /  {name}  {dot}  {view.y+1:,}/{count.get(state,0):,}"
            if len(lines)>detail_rows:
                title += f"  {dot}  Lines {detail_start+1}-{detail_start+detail_rows}/{len(lines)}"
            put(detail_y+1, 1, title, style=accent)
            for n, row in enumerate(lines[detail_start:detail_start+detail_rows]):
                y = detail_y+2+n
                if split:
                    put(y, 1+detail_width, vertical, style=divider)
                for i, item in enumerate(row):
                    if item is not None:
                        line, label = item
                        x = 1+i*(detail_width+2)
                        put(y, x, line, detail_width, BOLD if label=="Task" else RESET)
                        if line.startswith(label+":") and label!="Task":
                            put(y, x, label+":", style=blocked_style if label=="Blocked" else muted)
        if footer_rows>=2:
            put(footer,1,"↑↓ Scroll details  Enter Back" if expanded else "←→ Column  ↑↓ Task  Enter Detail",style=muted)
            put(footer+1,1,"p Projects  / Search  r  "+close_hint,style=muted)
            if footer_rows==3:
                put(footer+2,1,"PgUp/Dn Page  Home/End",style=muted)
        elif w >= 85:
            put(footer, 1, "↑↓ Scroll details  Enter/Esc Back  "+close_hint if expanded else
                "←→ Columns  ↑↓ Tasks  PgUp/PgDn Page  Home/End  Enter Details  p Projects  / Search  r Refresh  "+close_hint, style=muted)
        else:
            put(footer, 1, close_hint if embedded else "q / F6 Back", style=muted)
        flush()
        k=win.getch()
        if k==ord("q") or k in exit_keys:
            break
        if not view.sync():
            notice="Selected task no longer matches; select another."
            expanded=False
        if k==27:
            if expanded:
                expanded,detail_start=False,0
            elif view.query:
                view.filter_tasks("")
                notice=""
            else:
                break
        elif k==ord("p") and w>=15 and h>=7:
            picker=Projects(view.db,view.scope)
        elif k==ord("/") and w>=15 and h>=3:
            value=prompt("Search tasks: ","")
            if value is quit_search:break
            if value is not None:
                expanded,detail_start,notice=False,0,""
                view.filter_tasks(value)
        elif k==ord("r"):
            kept=view.reload()
            notice="" if kept else "Selected task no longer matches; select another."
            expanded=expanded and kept
            detail_start=0
        elif k in (10,13,c.KEY_ENTER):
            expanded,detail_start=not expanded and view.ids[view.col] is not None,0
            detail_id=view.ids[view.col] if expanded else None
        elif expanded:
            target=move(k,detail_start,max(1,detail_rows),max(0,len(lines)-detail_rows),c)
            if target is not None:
                detail_start=target
        elif k in (c.KEY_LEFT,ord("h"),c.KEY_RIGHT,ord("l")):
            view.col=(view.col+(-1 if k in (c.KEY_LEFT,ord("h")) else 1))%len(STATES)
            detail_start,notice=0,""
        else:
            target=move(k,view.y,height,max(0,view.counts.get(STATES[view.col][0],0)-1),c)
            if target is not None:
                view.y,detail_start,notice=target,0,""


def curses_board(win, view, c):
    win.keypad(True)
    c.curs_set(0)
    if c.has_colors():
        c.use_default_colors()
    win.refresh()
    interactive(win, view, c)


class WindowsInput:
    """Native console keys, no third-party curses renderer in the ConPTY."""
    COLORS = 256
    KEY_LEFT, KEY_RIGHT, KEY_UP, KEY_DOWN = 260, 261, 259, 258
    KEY_NPAGE, KEY_PPAGE, KEY_ENTER, KEY_BACKSPACE, KEY_F6, KEY_RESIZE = 338, 339, 343, 263, 270, 410
    KEY_HOME, KEY_END, KEY_F2 = 262, 360, 266
    SPECIAL = {"K": KEY_LEFT, "M": KEY_RIGHT, "H": KEY_UP, "P": KEY_DOWN,
               "Q": KEY_NPAGE, "I": KEY_PPAGE, "G": KEY_HOME, "O": KEY_END, "<": KEY_F2, "@": KEY_F6}

    def __init__(self, keyboard, size):
        self.keyboard, self.size = keyboard, size

    def has_colors(self):
        return True

    def getmaxyx(self):
        size = self.size()
        return size.lines, size.columns

    def get_wch(self):
        import time
        size = self.getmaxyx()
        while not self.keyboard.kbhit():
            if self.getmaxyx() != size:
                return self.KEY_RESIZE
            time.sleep(.04)
        ch = self.keyboard.getwch()
        if ch in ("\x00", "\xe0"):
            return self.SPECIAL.get(self.keyboard.getwch(), 0)
        return ch

    def getch(self):
        ch = self.get_wch()
        return ord(ch) if isinstance(ch, str) else ch


@contextmanager
def windows_console():
    import ctypes
    from ctypes import wintypes
    import msvcrt

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetConsoleMode.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
    kernel.SetConsoleMode.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel.GetConsoleMode.restype = kernel.SetConsoleMode.restype = wintypes.BOOL
    saved = []
    entered = False
    try:
        # Input: extended flags, no line/echo/quick-edit/VT input. Output:
        # processed output plus virtual-terminal processing.
        for stream, enable, disable in ((sys.stdin, 0x0080, 0x0246), (sys.stdout, 0x0005, 0)):
            handle = msvcrt.get_osfhandle(stream.fileno())
            mode = wintypes.DWORD()
            if not kernel.GetConsoleMode(handle, ctypes.byref(mode)):
                raise ctypes.WinError(ctypes.get_last_error())
            if not kernel.SetConsoleMode(handle, (mode.value | enable) & ~disable):
                raise ctypes.WinError(ctypes.get_last_error())
            saved.append((handle, mode.value))
        # Alternate buffer, hidden cursor, no auto-wrap. Explicit cursor
        # addresses and an entire ANSI frame replace console/curses redraws.
        sys.stdout.write("\x1b[?1049h\x1b[?25l\x1b[?7l")
        sys.stdout.flush()
        entered = True
        yield WindowsInput(msvcrt, lambda: os.get_terminal_size(sys.stdout.fileno()))
    finally:
        try:
            if entered:
                sys.stdout.write(RESET + "\x1b[?7h\x1b[?25h\x1b[?1049l")
                sys.stdout.flush()
        finally:
            for handle, mode in reversed(saved):
                kernel.SetConsoleMode(handle, mode)


def run_board(db, scope=None):
    # mode=ro deliberately fails on a missing DB: opening a board never creates or migrates one.
    conn = sqlite3.connect(Path(db).expanduser().resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    try:
        view = View(conn, scope)
        if not (sys.stdin.isatty() and sys.stdout.isatty()):
            plain(view)
            return
        if os.name == "nt":
            with windows_console() as terminal:
                interactive(terminal, view, terminal, ascii_chrome=True)
        else:
            try:
                import curses
            except ImportError:
                plain(view)
                return
            curses.wrapper(curses_board, view, curses)
    finally:
        conn.close()
