"""Real Linux PTY black box: invoked by ui::tests::real_cli_pty; no runtime dependency."""
import os
from pathlib import Path
import re
import sys
import time
import json
import pexpect
import pyte

def cells(screen):
    # pyte 0.8.2 display indexes n[0] on wide-char continuation cells after a resize/diff.
    return "\n".join("".join(screen.buffer[y][x].data for x in range(screen.columns)) for y in range(screen.lines))

def capture(screen, name, light):
    if not os.getenv("SUPERAGENT_SCREENSHOTS"): return
    from PIL import Image, ImageDraw, ImageFont
    import unicodedata
    basedir = Path(os.environ["SUPERAGENT_SCREENSHOTS"])
    basedir.mkdir(exist_ok=True,parents=True)
    scale, height = 10, 20
    regular = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",16)
    cjk=next(iter(Path("/usr/share/fonts").rglob("NotoSansCJK-Regular.ttc")),None)
    fallback=ImageFont.truetype(str(cjk),16) if cjk else regular
    fg, bg = ("#30343b","#f9f9f9") if light else ("#dce1e8","#171b20")
    image=Image.new("RGB",(screen.columns*scale+16,screen.lines*height+16),bg)
    draw=ImageDraw.Draw(image)
    def color(value,default):
        return "#"+value if re.fullmatch("[0-9a-fA-F]{6}",value) else default
    for y in range(screen.lines):
        for x in range(screen.columns):
            c=screen.buffer[y][x];cellbg=color(c.bg,bg);cellfg=color(c.fg,fg)
            if c.reverse:cellfg,cellbg=cellbg,cellfg
            xx,yy=x*scale+8,y*height+8
            if cellbg!=bg:draw.rectangle((xx,yy,xx+scale-1,yy+height-1),fill=cellbg)
    for y in range(screen.lines):
        for x in range(screen.columns):
            c=screen.buffer[y][x]
            if not c.data.strip():continue
            is_cjk=any(unicodedata.east_asian_width(ch) in ("W","F") for ch in c.data)
            draw.text((x*scale+8,y*height+6),c.data,font=fallback if is_cjk else regular,fill=color(c.bg,bg) if c.reverse else color(c.fg,fg))
    image.save(basedir/(name+".png"))
    (basedir/(name+".txt")).write_text(cells(screen),encoding="utf8")

def case(binary,db,wide):
    w,h=(120,35) if wide else (60,20)
    env={**os.environ,"TERM":"xterm-256color","MINICORE_THEME":"dark" if wide else "light"}
    env.pop("NO_COLOR",None)
    p=pexpect.spawn(binary,["chat","--db",db],env=env,dimensions=(h,w),timeout=8)
    screen=pyte.Screen(w,h);stream=pyte.ByteStream(screen)
    def until(label, timeout=12):
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            now=cells(screen)
            if label in now:return
            try: stream.feed(p.read_nonblocking(40960,timeout=min(.3,max(.01,deadline-time.monotonic()))))
            except pexpect.EOF: raise AssertionError(f"panel exited while waiting for {label!r}:\n"+cells(screen))
            except pexpect.TIMEOUT:pass
        raise AssertionError(f"missing {label!r}\n"+ cells(screen))
    def send(a):p.send(a if isinstance(a,bytes) else a.encode())
    def paste(text):send(b"\x1b[200~"+text.encode()+b"\x1b[201~")
    try:
        until("Investigate the weekly build.")
        if wide:
            paste("第一条消息\n保留换行");until("保留换行");send(b"\r");until("Received by Super-agent");paste("draft survives navigation");until("draft survives navigation")
        if wide:until("ACTIVE EXECUTORS")
        capture(screen,("wide-dark" if wide else "narrow-light")+"-chat",not wide)
        send(b"\x05");until("Active Executors");until("Unavailable")
        capture(screen,("wide-dark" if wide else "narrow-light")+"-executors-unavailable",not wide)
        send(b"\x1b");until("Investigate")
        if wide:until("draft survives navigation")
        send(b"\x1bOQ");until("Automations");send(b"4");until("Weekly build")
        capture(screen,("wide-dark" if wide else "narrow-light")+"-work",not wide)
        send(b"\r");until("ACCEPTANCE");until("Explain the cause.");send(b"\x0f");until("Trace")
        send(b"\x1b");until("Task details");send(b"\x1b");until("Automations");send(b"\x1b");until("Investigate")
        if wide:until("draft survives navigation")
        send(b"\x0b");until("Filter / Search");paste("Weekly");send(b"\r");until("Filter: Weekly")
        send(b"\x1b");until("Investigate")
        if not wide:
            send(b"\r");until("Received by Super-agent")
            burst=b"".join(b"\x1b[200~"+f"parallel-input-{i:02}".encode()+b"\x1b[201~\r" for i in range(20))
            send(burst);until("parallel-input-19",20)
        send(b"\x11");p.expect(pexpect.EOF);p.close();assert p.exitstatus==0
    finally:
        if p.isalive():p.terminate(force=True)
if __name__=="__main__":
    case(sys.argv[1],sys.argv[2],True)
    case(sys.argv[1],sys.argv[2],False)
    print(json.dumps({"unix_pty":"passed","themes":["dark 120x35","light 60x20"],"backend":"real SQLite and authenticated extension IPC","host_or_model":"not involved"}))
