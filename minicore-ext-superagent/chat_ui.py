"""Super-agent's local, read-only work surface and durable-chat client."""
import os
import queue
import re
import sqlite3
import sys
import threading
import time
import uuid
from datetime import datetime
from contextlib import closing
from collections import namedtuple
from itertools import groupby
from pathlib import Path

from board import RESET, BOLD, cells, clip, safe_text, wrap, palette, View, interactive
from chat_store import ChatClient

PAGE = 50
MAX_DRAFT = 32768


def short(value):
    return str(value or "")[:8]



# A line retains its message ID across reflow and arrival of new messages.
# Spans contain only display text; all terminal escapes are owned by render().
Line = namedtuple("Line", "key spans role meta", defaults=("",))
INLINE = re.compile(r"(`[^`\n]+`|\*\*[^*\n]+\*\*)")


def visual_rows(text, width, role="text", *, markup=False, verbatim=False):
    """Bounded cell wrapping with simple bold/inline-code spans, no HTML or links."""
    width=max(1,width)
    raw=safe_text(text.expandtabs(4))
    pieces=INLINE.split(raw) if markup else (raw,)
    glyphs=[]
    for i,piece in enumerate(pieces):
        style=role
        if markup and i%2:
            if piece.startswith("`"):piece,style=piece[1:-1],"inline"
            else:piece,style=piece[2:-2],"strong"
        glyphs.extend((ch,style,cells(ch)) for ch in piece)
    if not glyphs:
        yield (("",role),),0
        return
    at=0
    while at<len(glyphs):
        end,size,boundary=at,0,at
        while end<len(glyphs) and size+glyphs[end][2]<=width:
            if end>at and (glyphs[end-1][0].isspace() or glyphs[end-1][2]==2 or glyphs[end][2]==2):boundary=end
            size+=glyphs[end][2];end+=1
        if end<len(glyphs) and not verbatim and boundary>at:end=boundary
        if end==at:
            yield (("?",role),),at
            at+=1
            continue
        spans=tuple(("".join(x[0] for x in group),style) for style,group in groupby(glyphs[at:end],lambda x:x[1]))
        yield spans,at
        at=end
        if not verbatim:
            while at<len(glyphs) and glyphs[at][0].isspace():at+=1


def message_rows(text,width,user=False):
    """Preserve user content and fenced code verbatim; format common assistant Markdown."""
    code=False;offset=0;rows=[]
    for raw in text.split("\n"):
        stripped=raw.strip()
        if not user and stripped.startswith("```"):
            if code:code=False
            else:
                code=True
                label=stripped[3:].strip() or "code"
                rows.append((offset,((label,"code_label"),),"code"))
            offset+=len(raw)+1
            continue
        if user or code:
            role="user" if user else "code"
            for spans,at in visual_rows(raw,width,role,markup=False,verbatim=True):
                rows.append((offset+at,spans,role))
        else:
            role,prefix,body="text","",raw
            heading=re.match(r"^\s*#{1,6}\s+(.+)$",raw)
            bullet=re.match(r"^(\s*)(?:[-+*]|(\d+[.)]))\s+(.*)$",raw)
            if heading:role,body="heading",heading[1]
            elif bullet:
                prefix=" "*min(6,len(bullet[1]))+(bullet[2] or "•")+" "
                body=bullet[3]
            elif stripped.startswith(">"):
                prefix,body,role="│ ",stripped[1:].lstrip(),"quote"
            indent=min(width-1,sum(map(cells,prefix)))
            for i,(spans,at) in enumerate(visual_rows(body,max(1,width-indent),role,markup=True)):
                if prefix:spans=((prefix if i==0 else " "*indent,role),)+spans
                rows.append((offset+at,spans,role))
        offset+=len(raw)+1
    return rows


def chat_palette(c):
    """Native MiniCore 0.26.12 role colors; never repaint the terminal background."""
    styles=palette(c)
    out={**styles,"text":RESET,"meta":styles["muted"],"heading":styles["accent"],"strong":BOLD,
         "inline":styles["accent"],"quote":styles["muted"],"surface":RESET,"user":RESET,
         "user_meta":styles["muted"],"code":RESET,"code_label":styles["muted"],"code_surface":RESET}
    if "NO_COLOR" in os.environ or not c.has_colors() or c.COLORS<256:return out
    light=os.environ.get("COLORFGBG", "").split(";")[-1] in ("7","9","10","11","12","13","14","15","231","255")
    fg,meta,dim,accent,surface,card,code,success,failure,border = (
        ("2b2f38","6c6f85","4c4f69","1e66f5","e6e9ef","dfe3eb","1e66f5","40a02b","d20f39","acb0be") if light else
        ("d9deed","838ba7","a6adc8","89b4fa","313244","282b3d","cba6f7","a6e3a1","f38ba8","585b70"))
    def rgb(value,bg=False):return "\x1b["+str(48 if bg else 38)+";2;"+";".join(str(int(value[i:i+2],16)) for i in (0,2,4))+"m"
    def tint(value,bg=None,bold=False):return RESET+rgb(value)+(rgb(bg,True) if bg else "")+("\x1b[1m" if bold else "")
    out.update(accent=tint(accent),muted=tint(dim),meta=tint(meta),divider=tint(border),done=tint(success),blocked=tint(failure),
               heading=tint(accent,bold=True),inline=tint(code),quote=tint(dim),surface=tint(fg,surface),user=tint(fg,surface),
               user_meta=tint(meta,surface),code=tint(dim,card),code_label=tint(meta,card),code_surface=tint(dim,card))
    return out

def sidebar_snapshot(path):
    """Ledger projection, not a claim about Host runtime state."""
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=.5)) as db:
        db.execute("BEGIN")
        counts = dict(db.execute("SELECT status,count(*) FROM tasks GROUP BY status"))
        blocked = db.execute("SELECT count(*) FROM tasks WHERE blocked_reason IS NOT NULL AND blocked_reason!=''").fetchone()[0]
        projects = db.execute("SELECT count(DISTINCT scope) FROM tasks").fetchone()[0]
        states = "('pending','bound','dispatched','waiting','unknown')"
        total = db.execute("SELECT count(*) FROM assignments WHERE status IN " + states).fetchone()[0]
        workers = db.execute("SELECT t.title,a.status,a.session_id,(SELECT r.summary FROM reports r "
            "WHERE r.assignment_id=a.id ORDER BY r.created_at DESC,r.id DESC LIMIT 1) "
            "FROM assignments a JOIN tasks t ON t.id=a.task_id WHERE a.status IN " + states +
            " ORDER BY a.updated_at DESC,a.id DESC LIMIT 4").fetchall()
    return counts, blocked, projects, total, workers


class ChatIO:
    """Keep socket/SQLite latency off the terminal input/render thread."""
    def __init__(self, path, client=None):
        self.path, self.client = path, client or ChatClient(path)
        self.requests, self.events = queue.Queue(), queue.Queue()
        self.stop = threading.Event()
        self.paused = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        latest, deadline, sidebar_deadline, state_deadline = None, 0., 0., 0.
        unsettled=set()

        def track(rows):
            for row in rows:
                if row["state"] in ("pending","claimed"):
                    unsettled.add(row["seq"])
                else:
                    unsettled.discard(row["seq"])

        def page(kind,result):
            track(result["items"])
            self.events.put((kind,result))
        while not self.stop.is_set():
            try:
                kind, args = self.requests.get(timeout=.08)
            except queue.Empty:
                kind = None
            if kind == "stop":
                return
            if kind:
                try:
                    if kind == "submit":
                        row = self.client.submit(*args)
                        track([row])
                        self.events.put(("sent", row))
                    elif kind == "older":
                        result = self.client.history(before_seq=args[0], limit=PAGE)
                        page("older",result)
                except (OSError, ValueError, TimeoutError) as exc:
                    self.events.put(("failed", (kind, args[0], str(exc))))
            now = time.monotonic()
            if now >= deadline and self.requests.empty() and not self.paused.is_set():
                try:
                    if latest is None:
                        result = self.client.history(limit=PAGE)
                        page("initial",result)
                    else:
                        result = self.client.history(after_seq=latest, limit=PAGE)
                        page("new",result)
                    if result["items"]:
                        latest = result["items"][-1]["seq"]
                    elif latest is None:
                        latest = 0
                    if now >= state_deadline:
                        self.events.put(("status", self.client.status()))
                        # Current states can change without adding a new message.
                        recent = self.client.history(limit=PAGE)
                        page("refresh",recent)
                        # More than one page can be queued while the Router is busy.
                        # Check the oldest loaded nonterminal row as well as the tail.
                        if unsettled and recent["items"] and min(unsettled)<recent["items"][0]["seq"]:
                            page("refresh",self.client.history(after_seq=min(unsettled)-1,limit=PAGE))
                        state_deadline = now + .8
                    deadline = now + (.05 if result["has_more"] and latest else .4)
                except (OSError, ValueError, TimeoutError) as exc:
                    self.events.put(("offline", str(exc)))
                    deadline = now + 1.
            if now >= sidebar_deadline and self.requests.empty() and not self.paused.is_set():
                try:
                    self.events.put(("sidebar", sidebar_snapshot(self.path)))
                except sqlite3.Error:
                    self.events.put(("sidebar", None))
                sidebar_deadline = now + 2.

    def close(self):
        self.stop.set()
        self.requests.put(("stop", ()))
        self.thread.join(timeout=2.)


class Draft:
    def __init__(self):
        self.text, self.cursor = "", 0

    def insert(self, text):
        text = text.replace("\r\n", "\n").replace("\r", "\n")
        value = self.text[:self.cursor] + text + self.text[self.cursor:]
        if len(value.encode("utf-8")) > MAX_DRAFT:
            return False
        self.text, self.cursor = value, self.cursor + len(text)
        return True

    def backspace(self):
        if self.cursor:
            self.text = self.text[:self.cursor-1] + self.text[self.cursor:]
            self.cursor -= 1

    def delete(self):
        self.text = self.text[:self.cursor] + self.text[self.cursor+1:]

    def line_edge(self,end=False):
        self.cursor=(self.text.find("\n",self.cursor) if end else self.text.rfind("\n",0,self.cursor)+1)
        if self.cursor<0:self.cursor=len(self.text)

    def vertical(self,delta):
        start=self.text.rfind("\n",0,self.cursor)+1
        end=self.text.find("\n",self.cursor)
        if delta<0 and start:
            prev=self.text.rfind("\n",0,start-1)+1
            self.cursor=min(start-1,prev+self.cursor-start)
        elif delta>0 and end>=0:
            next_end=self.text.find("\n",end+1)
            self.cursor=min(len(self.text) if next_end<0 else next_end,end+1+self.cursor-start)

    def lines(self, width):
        """Wrap by terminal cells, preserving a cursor position in the draft."""
        rows, size, cursor = [""], 0, (0, 0)
        width = max(1, width)
        for i, char in enumerate(self.text):
            if char == "\n":
                if i == self.cursor:
                    cursor = len(rows)-1, size
                rows.append("")
                size = 0
                continue
            char = safe_text(char)
            n = cells(char)
            if n > width:
                char, n = "?", 1
            if size+n > width:
                rows.append("")
                size = 0
            if i == self.cursor:
                cursor = len(rows)-1,size
            rows[-1] += char
            size += n
        if self.cursor == len(self.text):
            cursor = len(rows)-1,size
        if cursor[1] >= width:
            if cursor[0]+1 == len(rows):
                rows.append("")
            cursor = cursor[0]+1,0
        return rows,cursor


class Chat:
    def __init__(self, io):
        self.io = io
        self.rows, self.pending = {}, {}
        self.draft = Draft()
        self.status, self.sidebar = None, None
        self.connected, self.more, self.loading = False, False, False
        self.anchor, self.pull_up = None, False  # None follows the newest message.
        self.height = 1
        self.layout = None
        self.body_cache = {}
        self.unseen = 0
        self.notice = "Connecting to Super-agent…"

    def merge(self, rows):
        changed = False
        latest=max(self.rows,default=0)
        for row in rows:
            if self.anchor is not None and row["seq"]>latest and row["seq"] not in self.rows:
                self.unseen+=1
            if self.rows.get(row["seq"]) != row:
                self.rows[row["seq"]] = row
                changed = True
            if self.pending.pop(row["id"], None) is not None:
                changed = True
        if changed:
            self.layout = None
            if not self.pending and self.notice.startswith("Submit not confirmed"):
                self.notice = ""
        return changed

    def poll(self):
        changed = False
        while True:
            try:
                kind, value = self.io.events.get_nowait()
            except queue.Empty:
                return changed
            if kind in ("initial", "older", "new", "refresh"):
                changed |= self.merge(value["items"])
                if kind in ("initial", "older"):
                    self.more = value["has_more"]
                    self.loading = False
                    self.pull_up = kind == "older" and bool(value["items"])
                    changed = True
            elif kind == "sent":
                changed |= self.merge([value])
            elif kind == "failed":
                op, ident, error = value
                if op == "submit" and ident in self.pending:
                    self.pending[ident]["state"] = "uncertain"
                    self.layout = None
                elif op == "older":
                    self.loading = False
                self.notice = f"{op.capitalize()} not confirmed; " + ("Ctrl+R retries same ID." if op == "submit" else "PgUp retries.")
                changed = True
            elif kind == "status":
                changed |= self.status != value or not self.connected
                self.status, self.connected = value, True
                if self.notice == "Connecting to Super-agent…" or self.notice.startswith("Connection unavailable"):
                    self.notice = ""
                    changed = True
            elif kind == "sidebar":
                changed |= self.sidebar != value
                self.sidebar = value
            elif kind == "offline":
                changed |= self.connected or not self.notice.startswith("Connection unavailable")
                self.connected = False
                if not self.notice or self.notice.startswith("Connecting"):
                    self.notice = "Connection unavailable; input remains editable."
        return changed

    def submit(self):
        text = self.draft.text
        if not text.strip():
            return
        ident = uuid.uuid4().hex
        self.pending[ident] = {"id":ident,"text":text,"direction":"user","state":"sending"}
        self.io.requests.put(("submit",(ident,text)))
        self.draft = Draft()
        self.layout = None
        self.anchor, self.notice, self.unseen = None,"",0

    def retry(self):
        for row in self.pending.values():
            if row["state"] == "uncertain":
                row["state"] = "sending"
                self.io.requests.put(("submit",(row["id"],row["text"])))
        self.notice = ""
        self.layout = None

    def lines(self, width):
        """Render presentation roles, never combine independent reply messages."""
        if self.layout is not None and self.layout[0]==width:return self.layout[1]
        lines=[]
        rows=[self.rows[n] for n in sorted(self.rows)]+list(self.pending.values())
        for row in rows:
            key=row["id"];user=row["direction"]=="user"
            stamp=datetime.fromtimestamp(row["created_at"]/1000).strftime("%H:%M · %m-%d") if row.get("created_at") else ""
            if key not in self.body_cache or self.body_cache[key][0]!=width:
                self.body_cache[key]=width,message_rows(row["text"],max(1,width),user)
            body=self.body_cache[key][1]
            if user:
                state={"pending":"Queued","claimed":"Claimed","handled":"","unknown":"Needs review","sending":"Sending…","uncertain":"Not confirmed"}.get(row.get("state"),"Received")
                meta=" · ".join(v for v in (state,stamp,"#"+short(key)) if v)
                lines.append(Line((key,-3),(),"user"))
                inline=len(body)==1 and sum(cells(c) for t,_ in body[0][1] for c in t)+2+sum(map(cells,meta))<=width
                for at,spans,role in body:lines.append(Line((key,at),spans,role,meta if inline else ""))
                if not inline:lines.append(Line((key,-2),(),"user",meta))
                lines.append(Line((key,-1),(),"user"))
            else:
                lines.extend(Line((key,at),spans,role) for at,spans,role in body)
                meta=[str(row.get("kind") or "reply").capitalize()]
                if row.get("reply_to"):meta.append("Reply to #"+short(row["reply_to"]))
                if row.get("task_id"):meta.append("Task #"+short(row["task_id"]))
                if row.get("report_id"):meta.append("Report #"+short(row["report_id"]))
                if stamp:meta.append(stamp)
                for n,line in enumerate(wrap(" · ".join(meta),max(1,width))):
                    lines.append(Line((key,-10-n),((line,"meta"),),"meta"))
            lines.append(Line((key,-100),(),"gap"))
        self.layout=width,lines
        return lines

    def top(self,lines,height):
        end=max(0,len(lines)-height)
        if self.anchor is None:return end
        candidates=[]
        for n,line in enumerate(lines):
            if line.key==self.anchor:return min(n,end)
            if line.key[0]==self.anchor[0]:candidates.append((abs(line.key[1]-self.anchor[1]),n))
        return min(min(candidates)[1],end) if candidates else 0

    def latest(self):self.anchor,self.unseen=None,0

    def scroll(self,lines,delta):
        if not lines:return
        end=max(0,len(lines)-self.height)
        n=min(end,max(0,self.top(lines,self.height)+delta))
        if n==end:self.latest()
        else:self.anchor=lines[n].key
        if delta<0 and n==0 and self.more and not self.loading and self.rows:
            self.loading=True
            self.io.requests.put(("older",(min(self.rows),)))


def render(chat, win, c, output, windows=False):
    h,w = win.getmaxyx()
    sidebar = 34 if w >= 105 else 0
    main = w-sidebar
    colors=chat_palette(c)
    frame=[RESET,"\x1b[H\x1b[2J"]
    def put(y,x,value,width,style=RESET):
        if 0<=y<h and 0<=x<w-1 and width>0:
            content=clip(value,min(width,w-1-x))
            if content:frame.extend((f"\x1b[{y+1};{x+1}H",style,content))

    rail="|" if windows else "│"
    body_x=4 if main>=12 else 2
    body_width=max(1,main-body_x-2)
    def surface(y,kind="user"):
        if kind=="user":put(y,1,rail,1,colors["accent"])
        put(y,2," "*max(0,main-4),main-4,colors["surface" if kind=="user" else "code_surface"])
    def paint_line(y,line):
        if line.role=="gap":return
        if line.role in ("user","code"):surface(y,line.role)
        x=body_x
        for text,style in line.spans:
            if windows and style not in ("user","code"):text=text.replace("•","-").replace("│",">")
            put(y,x,text,body_width-(x-body_x),colors.get(style,RESET))
            x+=sum(map(cells,text))
        if line.meta:
            meta=clip(line.meta,body_width)
            put(y,body_x+max(0,body_width-sum(map(cells,meta))),meta,body_width,colors["user_meta"])

    put(0,1,"Super-agent",main-2,colors["accent"])
    status=chat.status or {}
    router=str(status.get("router_state") or "Connected").capitalize()
    state=(f"{router} · Queue {status.get('pending',0)} · Picked {status.get('claimed',0)} · Unknown {status.get('unknown',0)}" if main<75 else
           f"Router: {router} · Inbox queued {status.get('pending',0)} · Claimed {status.get('claimed',0)} · Needs review {status.get('unknown',0)}") if chat.connected else "Offline · draft retained; reconnecting"
    put(1,1,state,main-2,colors["meta"] if chat.connected else colors["blocked"])
    editor,cursor=chat.draft.lines(body_width)
    tiny=h<9 or main<20
    footer=1 if tiny or main>=95 else 2
    # The native composer has a four-row minimum surface, while tiny terminals
    # retain at least one input row. The content region grows with the draft.
    max_body=1 if tiny else max(1,min(10,h//4))
    body_count=min(max_body,max(min(2,max_body),len(editor)))
    pad=1 if h>=12 else 0
    edit_count=body_count+2*pad
    edit_start=max(0,min(cursor[0]-body_count+1,len(editor)-body_count))
    edit_y=max(2,h-footer-edit_count)
    notice_y=edit_y-1
    chat.height=max(1,notice_y-3)
    visible_height=0 if tiny else max(0,notice_y-3)
    lines=chat.lines(body_width)
    if chat.pull_up:
        chat.pull_up=False
        chat.scroll(lines,-max(1,chat.height-2))
    start=chat.top(lines,chat.height)
    if visible_height and chat.more and not start:put(2,body_x,"Earlier messages · PgUp",body_width,colors["meta"])
    elif visible_height and chat.anchor is not None:put(2,body_x,"Reading history · Ctrl+G latest",body_width,colors["meta"])
    if visible_height and not lines:put(3,body_x,"Start a conversation. You can send messages while tasks run.",body_width,colors["muted"])
    # Bottom-align short histories so the composer remains the focal point.
    visible=lines[start:start+visible_height]
    y0=3+max(0,visible_height-len(visible)) if lines else 3
    for n,line in enumerate(visible):paint_line(y0+n,line)
    if notice_y>=2:
        notice=chat.notice or ("Router wake blocked: "+str(status["wake_error"]) if status.get("wake_error") else "")
        history_hint=(f"{chat.unseen} new messages · Ctrl+G latest" if chat.unseen else "Ctrl+G latest") if chat.anchor is not None else ""
        put(notice_y,body_x,notice or ("Loading earlier messages…" if chat.loading else history_hint),body_width,colors["blocked"] if notice else colors["accent"])
    for n in range(edit_count):surface(edit_y+n)
    for n,line in enumerate(editor[edit_start:edit_start+body_count]):put(edit_y+pad+n,body_x,line,body_width,colors["user"])
    if not chat.draft.text:put(edit_y+pad,body_x,"Message…",body_width,colors["user_meta"])
    put(h-footer,1,"↵ Send F6 Back" if tiny else "Enter Send  Ctrl+N Newline  PgUp/Dn History  Ctrl+G Latest  F2 Board  F6 Back" if footer==1 else "Enter Send  ^N Newline  F2 Board",main-2,colors["meta"])
    if footer==2:put(h-1,1,"PgUp/Dn History  ^G Latest  F6 Back",main-2,colors["meta"])
    if any(r["state"]=="uncertain" for r in chat.pending.values()):put(h-1,max(1,main-18),"^R Retry",16,colors["blocked"])
    if sidebar:
        sx=main+1
        def side(y,text,style=RESET):
            if y<h-3:
                put(y,sx,text,sidebar-3,style)
        for y in range(h):
            put(y,main-1,"|" if windows else "│",1,colors["divider"])
        side(0,"Usage  /  Router",colors["accent"])
        ctx=status.get("router_context") or {}
        used,window=ctx.get("used_tokens"),ctx.get("window_tokens")
        if type(used) is int and type(window) is int and window>0:
            side(1,f"Context  {used:,} / {window:,}")
            filled=max(0,min(22,round(22*used/window)))
            side(2,("#" if windows else "█")*filled+("." if windows else "░")*(22-filled)+f" {used/window:.0%}",colors["done"])
        else:
            side(1,"Context unavailable",colors["muted"])
        prompt,generated=ctx.get("latest_prompt_tokens"),ctx.get("latest_generated_tokens")
        if type(prompt) is int or type(generated) is int:
            label={"single_request":"Last req I/O","turn_aggregate":"Last turn I/O"}.get(ctx.get("scope"),"I/O scope ?")
            fmt=lambda value:f"{value:,}" if type(value) is int else "?"
            side(3,f"{label} {fmt(prompt)} / {fmt(generated)}",colors["muted"])
        if ctx.get("source"):
            side(4,"Context: "+str(ctx["source"]),colors["muted"])
        side(5,"Native /usage for totals",colors["muted"])
        side(7,"Projects & Tasks [F2]",colors["accent"])
        if chat.sidebar is None:
            side(9,"Ledger unavailable",colors["muted"])
        else:
            counts,blocked,projects,total,ledger_workers=chat.sidebar
            side(8,f"{projects:,} projects  ·  {sum(counts.values()):,} tasks",colors["muted"])
            side(9,f"To do {counts.get('todo',0):,}  ·  Backlog {counts.get('backlog',0):,}")
            side(10,f"In progress {counts.get('in_progress',0):,}  ·  Review {counts.get('review',0):,}")
            side(11,f"Done {counts.get('done',0):,}  ·  Blocked {blocked:,}",colors["blocked"] if blocked else colors["done"])
            side(13,f"Workers  /  {total:,} assignments",colors["accent"])
            observed={worker.get("session_id"):worker for worker in status.get("workers",[]) if worker.get("session_id")}
            y=14
            shown=0
            helpers=status.get("helpers") or []
            worker_end=h-8 if helpers else h-6
            for title,worker_state,session,summary in ledger_workers:
                if y+2>=worker_end:break
                actual=observed.get(session,{})
                side(y,title,BOLD)
                label=worker_state.capitalize()+(" · #"+short(session) if session else "")
                side(y+1,label,colors["muted"])
                host_state=actual.get("host_status")
                if host_state=="waiting_input":host_state="Needs input"
                side(y+2,"Host: "+str(host_state) if host_state else summary or "No report yet",colors["muted"])
                if host_state and summary and y+3<worker_end:
                    side(y+3,summary,colors["muted"])
                    y+=1
                y+=4
                shown+=1
            if shown<total and y<worker_end:side(y,f"+{total-shown:,} more in board",colors["muted"])
            if not ledger_workers:side(14,"No active assignments",colors["muted"])
            if h>=24:
                hy=min(max(16,y),h-7 if helpers else h-5)
                helper_total=status.get("helpers_total",len(helpers)) if "helpers" in status else None
                active=status.get("helpers_active",sum(h.get("state") in ("dispatched","unknown") for h in helpers))
                side(hy,f"Helpers  {active} open / {helper_total} linked" if helper_total is not None else "Helpers  /  observation unavailable",colors["accent"])
                if helper_total is not None and not helpers:side(hy+1,"No recent linked receipts",colors["muted"])
                if status.get("helper_error"):side(hy+2,"Receipt check unavailable",colors["blocked"])
                for i,helper in enumerate(helpers[:max(0,h-4-(hy+1))]):
                    side(hy+1+i,str(helper.get("member") or "Helper")+" · "+str(helper.get("state") or "unknown"),colors["muted"])
        put(h-3,sx,"F6 → /tasks (Helper)",sidebar-3,colors["muted"])
        put(h-2,sx,"F6 → /sessions (Worker)",sidebar-3,colors["muted"])
        put(h-1,sx,"Ledger ≠ Host runtime",sidebar-3,colors["muted"])
    cy=edit_y+pad+cursor[0]-edit_start
    cx=min(main-2,body_x+cursor[1])
    if 0<=cy<h-footer:
        frame.append(f"\x1b[{cy+1};{cx+1}H\x1b[?25h")
    output.write("".join(frame)+RESET)
    output.flush()
    return lines


def active_chat(win,c,chat,path,output=sys.stdout,windows=False):
    if not windows:
        win.keypad(True)
        c.curs_set(0)
        win.refresh()
        mousemask=getattr(c,"BUTTON4_PRESSED",0)|getattr(c,"BUTTON5_PRESSED",0)
        c.mousemask(mousemask)
    # The native TUI forwards bracketed paste if the PTY requests it.
    output.write("\x1b[?2004h")
    output.flush()
    last_size, dirty, pasted, frame_at = None, True, None,0.
    lines=[]
    board_db,board_view=None,None
    high_surrogate=None

    def read_key(timeout=80):
        if windows:
            end=time.monotonic()+timeout/1000
            while not win.keyboard.kbhit():
                if time.monotonic()>=end:
                    return None
                time.sleep(.01)
            return win.get_wch()
        win.timeout(timeout)
        try:
            return win.get_wch()
        except c.error:
            return None

    def board():
        nonlocal board_db,board_view
        chat.io.paused.set()
        output.write("\x1b[?2004l\x1b[?25l")
        output.flush()
        if not windows:
            c.mousemask(0)
            win.timeout(-1)
        try:
            if board_db is None:
                board_db=sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=2)
                board_view=View(board_db,None)
            else:
                board_view.reload()
            interactive(win,board_view,c,output=output,ascii_chrome=windows,embedded=True)
        except sqlite3.Error as exc:
            chat.notice="Board unavailable: "+str(exc)
        finally:
            chat.io.paused.clear()
            if not windows:c.mousemask(mousemask)
            output.write("\x1b[?2004h")
            output.flush()

    try:
        while True:
            size=win.getmaxyx()
            dirty |= chat.poll() or size!=last_size
            if dirty and pasted is None and (size!=last_size or time.monotonic()>=frame_at):
                lines=render(chat,win,c,output,windows)
                dirty,last_size,frame_at=False,size,time.monotonic()+.035
            key=read_key()
            if key is None:
                continue
            if isinstance(key,str) and 0xD800<=ord(key)<=0xDBFF:
                high_surrogate=ord(key)
                continue
            if high_surrogate is not None:
                if isinstance(key,str) and 0xDC00<=ord(key)<=0xDFFF:
                    key=chr(0x10000+((high_surrogate-0xD800)<<10)+(ord(key)-0xDC00))
                high_surrogate=None
            if key=="\x1b":
                seq=""
                for _ in range(5):
                    ch=read_key(20)
                    if not isinstance(ch,str):break
                    seq+=ch
                    if seq.endswith("~"):break
                if seq=="[200~": pasted=[]
                elif seq=="[201~" and pasted is not None:
                    if len(pasted)>MAX_DRAFT or not chat.draft.insert("".join(pasted)):
                        chat.notice="Draft exceeds size limit; paste not inserted."
                    pasted=None
                    dirty=True
                continue
            if pasted is not None:
                if isinstance(key,str) and (key.isprintable() or key in ("\n","\r","\t")) and len(pasted)<=MAX_DRAFT:
                    pasted.append(key)
                continue
            dirty=True
            if key in ("\x18",getattr(c,"KEY_F6",270)):
                if chat.pending:
                    chat.notice="Unconfirmed messages remain; retry or wait before closing."
                else:
                    return
            elif key in ("\x02",getattr(c,"KEY_F2",266)):
                board()
            elif key in ("\r","\n",c.KEY_ENTER):chat.submit()
            elif key=="\x0e":chat.draft.insert("\n")
            elif key=="\x12":chat.retry()
            elif key=="\x07":chat.latest()
            elif not windows and key==c.KEY_MOUSE:
                try:
                    _,x,y,_,buttons=c.getmouse()
                    if x<win.getmaxyx()[1]-(34 if win.getmaxyx()[1]>=105 else 0) and 2<=y<3+chat.height:
                        if buttons&getattr(c,"BUTTON4_PRESSED",0):chat.scroll(lines,-3)
                        elif buttons&getattr(c,"BUTTON5_PRESSED",0):chat.scroll(lines,3)
                except c.error:pass
            elif key in ("\x7f","\b",c.KEY_BACKSPACE):chat.draft.backspace()
            elif key==getattr(c,"KEY_DC",330):chat.draft.delete()
            elif key==c.KEY_LEFT:chat.draft.cursor=max(0,chat.draft.cursor-1)
            elif key==c.KEY_RIGHT:chat.draft.cursor=min(len(chat.draft.text),chat.draft.cursor+1)
            elif key==getattr(c,"KEY_HOME",262):chat.draft.line_edge()
            elif key==getattr(c,"KEY_END",360):chat.draft.line_edge(True)
            elif key in (c.KEY_UP,c.KEY_DOWN) and "\n" in chat.draft.text:chat.draft.vertical(-1 if key==c.KEY_UP else 1)
            elif key in (c.KEY_PPAGE,c.KEY_UP):chat.scroll(lines,-(max(1,chat.height-2) if key==c.KEY_PPAGE else 1))
            elif key in (c.KEY_NPAGE,c.KEY_DOWN):chat.scroll(lines,max(1,chat.height-2) if key==c.KEY_NPAGE else 1)
            elif isinstance(key,str) and key.isprintable():
                if not chat.draft.insert(key):chat.notice="Draft exceeds size limit."
    finally:
        if board_db is not None:board_db.close()
        if not windows:c.mousemask(0)
        output.write(RESET+"\x1b[?2004l\x1b[?25h")
        output.flush()


def run_chat(path):
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        raise ValueError("Chat requires an interactive terminal")
    io=ChatIO(path)
    chat=Chat(io)
    try:
        if os.name=="nt":
            from board import windows_console
            with windows_console() as terminal:
                active_chat(terminal,terminal,chat,path,windows=True)
        else:
            import curses
            curses.wrapper(lambda win:active_chat(win,curses,chat,path))
    finally:
        io.close()
