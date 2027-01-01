"""Paired Host/TUI PTY -> Work filters -> authenticated extension IPC/SQLite.

Offline synthetic tasks only. No model calls; Router tool mutations are covered
separately by the Rust store tests. Run with explicit paired binary paths:
  python tests/fixtures/task_tags_native.py --host HOST --tui TUI
      --extension EXTENSION --stock HOST_EXAMPLE_CONFIG
"""

import argparse
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time

import pexpect
import pyte
from native_host import call, native, prepare, wait_for, write_json


def run(args, base):
    db = prepare(args.host, args.extension, args.stock, base)
    # prepare may shut down before asynchronous extension startup on a cold run.
    with native(args.host, base):
        wait_for(lambda: call(db, 'status', {})['host_ready'])
    with sqlite3.connect(db) as c:
        now = int(time.time() * 1000)
        thread = c.execute("SELECT id FROM threads WHERE source_key='main_chat'").fetchone()[0]
        c.execute(
            "INSERT INTO events(id,thread_id,direction,kind,visibility_scope,source_key,"
            "received_at,state) VALUES('tag-origin',?,'user','chat','owner','main_chat',?,'handled')",
            (thread, now),
        )
        c.executemany(
            "INSERT INTO projects(id,name,scope,updated_at) VALUES(?,?,'owner',?)",
            [('terminal', 'Terminal UI', now), ('server', 'Host services', now)],
        )
        tasks = [
            ('terminal-ui', 'terminal', 'Shared task title', 'Terminal-specific goal', 'todo', ['windows', 'render']),
            ('server-ui', 'server', 'Shared task title', 'Server-specific goal', 'todo', ['windows']),
            ('terminal-linux', 'terminal', 'Linux only', 'Linux-specific goal', 'todo', ['linux', 'render']),
            ('terminal-done', 'terminal', 'Finished patch', 'Old goal', 'done', ['windows', 'render']),
            ('untagged', None, 'Untagged task', 'Unclassified goal', 'todo', []),
        ]
        for i, (tid, project, title, goal, status, tags) in enumerate(tasks):
            c.execute(
                "INSERT INTO tasks(id,project_id,scope,title,goal,acceptance,constraints,kind,"
                "status,revision,origin_event_id,created_at,updated_at) "
                "VALUES(?,?,'owner',?,?,'[]','[]','deliverable',?,1,'tag-origin',?,?)",
                (tid, project, title, goal, status, now, now + i),
            )
            c.executemany("INSERT INTO task_tags(task_id,tag) VALUES(?,?)", [(tid, tag) for tag in tags])
    cfg = base / "config"
    xp = cfg / "extensions.json"
    ext = json.loads(xp.read_text())
    entry = ext["extensions"]["superagent"]
    sid = entry["backend"]["settings"]["router_session"]
    entry["ui"] = {"tui": {"panels": [
        dict(id="chat", title="Superagent Chat", slot="workspace", requires_backend=True,
             command=str(args.extension), args=["chat", "--db", str(db)])
    ]}}
    write_json(xp, ext)

    def private_stderr():
        fd = os.open(base / "stderr", os.O_WRONLY | os.O_CREAT, 0o600)
        os.dup2(fd, 2)
        os.close(fd)

    w, h = 120, 35
    child = pexpect.spawn(
        str(args.tui),
        ['--config-dir', str(cfg), '--data-root', str(base / 'data'), '--session', sid,
         '--theme', 'dark'],
        cwd=str(base),
        env={**os.environ, 'HOME': str(base), 'TERM': 'xterm-256color',
             'MINICORE_MODEL_KEY': 'fixture-not-a-key'},
        dimensions=(h, w),
        preexec_fn=private_stderr,
    )
    screen = pyte.Screen(w, h)
    stream = pyte.ByteStream(screen)

    def until(*include, exclude=()):
        end = time.monotonic() + 15
        while time.monotonic() < end:
            text = "\n".join(
                "".join(screen.buffer[y][x].data for x in range(w)) for y in range(h)
            )
            if all(p in text for p in include) and not any(p in text for p in exclude):
                return text
            try:
                data = child.read_nonblocking(65535, .12)
                stream.feed(data)
                if b'\x1b[6n' in data:
                    child.send(b'\x1b[1;1R')
            except pexpect.TIMEOUT:
                pass
        raise AssertionError((include, exclude, text))

    def query(old, new):
        child.send(b'/')
        until('Filter / Search')
        child.send(b'\x7f' * len(old))
        if new:
            child.send(b'\x1b[200~' + new.encode() + b'\x1b[201~')
            until(new)
        child.send(b'\r')

    def work_ids(**filters):
        return {row['task_id'] for row in call(db, 'work_page', dict(mode='tasks', **filters))['rows']}

    checks = []
    try:
        until('Message')
        child.send(b'/superagent:ui:chat\r')
        until('Message Super-agent')
        child.send(b'\x1bOQ')
        until('Automations')
        child.send(b'4')
        until('Shared task title', 'Linux only', 'Finished patch', 'Untagged task', '#windows')
        checks.append('all includes tagged and untagged tasks')
        query('', 'tag:Windows')
        until('Filter: tag:Windows', 'Shared task title', 'Finished patch',
              exclude=('Linux only', 'Untagged task'))
        assert work_ids(tags=['Windows']) == {'terminal-ui', 'server-ui', 'terminal-done'}
        checks.append('canonical tag search across projects')
        combined = 'tag:windows tag:render project:terminal status:todo'
        query('tag:Windows', combined)
        until('Filter: ' + combined, 'Shared task title', '#render #windows',
              'Terminal-specific goal', exclude=('Finished patch', 'Linux only', 'Untagged task',
                                                  'Server-specific goal'))
        assert work_ids(tags=['windows', 'render'], project_id='terminal', status='todo') == {'terminal-ui'}
        checks.append('AND tags combined with project and status')
        child.send(b'\r')
        until('Task details', 'Tags · #render #windows', 'Terminal-specific goal')
        checks.append('task details show all canonical tags')
        child.send(b'\x1b')
        until('Filter: ' + combined, 'Shared task title')
        query(combined, '')
        until('Shared task title', 'Linux only', 'Finished patch', 'Untagged task',
              exclude=('Filter: ' + combined,))
        assert work_ids() == {x[0] for x in tasks}
        checks.append('clear filter restores all tasks')
        print(json.dumps({
            'via': 'paired Host/TUI + embedded real PTY/IPC; synthetic SQLite tasks',
            'checks': checks, 'model_calls': 0,
        }, indent=2))
    finally:
        if child.isalive():
            child.terminate(force=True)
        child.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('host', 'extension', 'tui', 'stock'):
        parser.add_argument('--' + arg, type=lambda v: Path(v).resolve(), required=True)
    with tempfile.TemporaryDirectory(prefix='sa-task-tags-pty-') as tmp:
        run(parser.parse_args(), Path(tmp))
