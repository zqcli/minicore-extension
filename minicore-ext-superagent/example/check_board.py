import json, os, pty, re, select, sqlite3, subprocess, sys, tempfile, time
from pathlib import Path
import fcntl, struct, termios
base=Path(__file__).resolve().parents[1]
board=[sys.executable,str(base/'superagent.py'),'board']
sys.path.insert(0, str(base))
from store import Store
with tempfile.TemporaryDirectory(prefix="minicore-pty-test-") as td:
  db=Path(td)/'fixture.sqlite3'
  store=Store(db)
  store.close()
  with sqlite3.connect(db) as cn:
    for i in range(50000):
        state=['backlog','todo','in_progress','review','done'][i%5]
        cn.execute('INSERT INTO tasks(id,title,goal,acceptance,scope,status,blocked_reason,updated_at,created_at) VALUES(?,?,?,?,?,?,?,?,?)',(str(i),'项目 F-工艺 '+str(i),'多方检验',json.dumps(['证据'],ensure_ascii=False),'Alpha',state,'等待' if i%7==0 else '',i,i))
  cn.close()
  baseline=db.read_bytes()
  out=subprocess.check_output(board+['--db',str(db)],text=True)
  assert 'In progress (10000)' in out and 'Done 10000/40000' in out
  print('snapshot 50k synthetic rows: 5 columns, 10k each')
  empty=Path(td)/'empty.sqlite3'; Store(empty).close()
  for fixture, rows, cols, term, mode in (
      (db,30,148,"xterm-256color","dark"),(db,24,48,"xterm-256color","dark"),
      (db,6,14,"xterm-256color","dark"),(db,24,48,"xterm","dark"),
      (db,24,48,"xterm-256color","plain"),(db,24,48,"xterm-256color","light"),
      (empty,30,148,"xterm-256color","dark"),(empty,30,148,"xterm-256color","light"),
      (empty,30,148,"xterm-256color","plain")):
    no_color=mode=="plain"
    master,slave=pty.openpty(); fcntl.ioctl(slave,termios.TIOCSWINSZ,struct.pack("HHHH",rows,cols,0,0))
    env=dict(os.environ,TERM=term,LC_ALL='C.UTF-8')
    env['COLORFGBG']='0;15' if mode=='light' else '15;0'
    env.pop('NO_COLOR',None)
    if no_color: env['NO_COLOR']=''
    proc=subprocess.Popen(board+['--db',str(fixture)],env=env,stdin=slave,stdout=slave,stderr=slave)
    os.close(slave)
    stream=b''
    def collect(t):
      global stream
      stop=time.monotonic()+t
      while time.monotonic()<stop:
        if not select.select([master],[],[],min(.05,max(0,stop-time.monotonic())))[0]: continue
        try: stream+=os.read(master,65536)
        except OSError: break
    t=time.monotonic()
    while 'Task board'.encode() not in stream and time.monotonic()-t<4: collect(.01)
    first=time.monotonic()-t
    assert 'Task board'.encode() in stream, stream
    assert b'\x1b[0;39;49m' in stream, 'missing default background reset'
    if no_color:
      assert b'38;5;' not in stream and b'48;5;' not in stream
    elif term=='xterm-256color':
      assert (b'38;5;25' if mode=='light' else b'38;5;111') in stream
    if fixture==empty:
      assert b'No tasks' in stream
    if term=='xterm' and not no_color:
      assert b'\x1b[34m' in stream and b'38;5;' not in stream
    for keys in ([b'l',b'j',b'\r',b'r',b'p',b'/',b'Alpha\r',b'\r',b'\x1b[17~'] if cols>=15 else [b'l',b'j',b'q']):
      os.write(master,keys); collect(.08)
    proc.wait(3); os.close(master)
    assert proc.returncode==0, (cols, proc.returncode,stream[-2048:])
    # Explicit black/other background is forbidden; the selected row is the only color background.
    reset=b"\x1b[0;39;49m"
    frames=stream[stream.index(reset):stream.rindex(reset)+len(reset)]
    backgrounds = set(re.findall(rb"\x1b\[(?:4[0-7]|10[0-7]|48;[0-9;]+)m", frames))
    expected = set() if no_color else {b"\x1b[44m"} if term == "xterm" else {
      b"\x1b[48;5;153m" if mode=="light" else b"\x1b[48;5;60m"}
    assert backgrounds == expected, (term, no_color, backgrounds)
    if cols >= 48:
      assert 'To do'.encode() in stream
    print(f'PTY {cols}x{rows} {term} {mode} {fixture.stem}: first frame {first:.3f}s; expected frame and clean exit')
  assert db.read_bytes()==baseline
  missing=Path(td)/'absent.sqlite3'
  bad=subprocess.run(board+['--db',str(missing)],capture_output=True,text=True)
  assert bad.returncode!=0 and not missing.exists()
  print('DB bytes unchanged; missing DB not created.')
