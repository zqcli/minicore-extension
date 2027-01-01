"""Real embedded terminal flow. Called by external_trigger_native.py --mode panel."""
import json
import os
import time

import pexpect
import pyte
import native_host as nh


def run_panel(r):
    with nh.native(r.args.host, r.root):
        r.ready()
        title = "Factory notice"
        tid = r.trigger(title, source="factory", effect={
            "kind": "notify", "target": {"kind": "router"}, "message": "Inspect station notice"
        })
    cfg = r.root / "config"
    file = cfg / "extensions.json"
    doc = json.loads(file.read_text())
    doc["extensions"]["superagent"]["ui"] = {"tui": {"panels": [
        dict(id="chat", title="Superagent Chat", slot="workspace", requires_backend=True,
             command=str(r.args.extension), args=["chat", "--db", str(r.db)])
    ]}}
    nh.write_json(file, doc)

    def private_stderr():
        fd = os.open(r.root / "native-ui.stderr", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        os.dup2(fd, 2)
        os.close(fd)

    w, h = (85, 26) if r.args.compact else (126, 40)
    theme = "light" if r.args.compact else "dark"
    proc = pexpect.spawn(str(r.args.tui), [
        "--config-dir", str(cfg), "--data-root", str(r.root / "data"), "--session", r.router, "--theme", theme
    ], cwd=str(r.root), dimensions=(h, w), preexec_fn=private_stderr,
        env={**os.environ, "HOME": str(r.root), "TERM": "xterm-256color", "MINICORE_MODEL_KEY": "local-fixture"})
    screen = pyte.Screen(w, h)
    stream = pyte.ByteStream(screen)

    def until(*need):
        until_time = time.monotonic() + 12
        while True:
            snapshot = "\n".join("".join(screen.buffer[y][x].data for x in range(w)).rstrip() for y in range(h))
            if all(t in snapshot for t in need):
                return snapshot
            if time.monotonic() > until_time:
                raise AssertionError((need, snapshot))
            try:
                data = proc.read_nonblocking(65535, .1)
                stream.feed(data)
                if b"\x1b[6n" in data:
                    proc.send(b"\x1b[1;1R")
            except pexpect.TIMEOUT:
                pass

    def toggle(label, outcome):
        proc.send(b"a")
        until(label)
        # This standalone notification deliberately has no linked Task/menu item.
        proc.send(b"\x1b[B\r")
        until("Confirm")
        proc.send(b"\r")
        r.check(lambda: r.query("SELECT enabled,revoked FROM triggers WHERE id=?", tid) == [(int(outcome == "enabled"), 0)])
        until(outcome + " · factory", title)

    try:
        until("Message")
        proc.send(b"/superagent:ui:chat\r")
        until("Message Super-agent")
        proc.send(b"\x1bOQ")
        until("Automations")
        proc.send(b"3")
        until("Schedules")
        proc.send(b"\t")
        until("Triggers", title)
        proc.send(b"\r")
        shot = until("Trigger ID:", tid, "Source:", "factory", "Action:", "State:", "enabled")
        if r.args.keep:
            (r.root / "trigger-detail.screen.txt").write_text(shot + "\n")
        proc.send(b"\x1b")
        toggle("Pause trigger", "paused")
        toggle("Resume trigger", "enabled")
        # Switch back, proving the existing schedule list and new trigger view coexist.
        proc.send(b"\t")
        until("Schedules")
        return dict(embedded_pty=True, dimensions=[w, h], theme=theme, native_command="/superagent:ui:chat", taskless_notify_trigger=tid,
                    trigger_details=True, owner_pause_resume=True, schedules_still_accessible=True)
    finally:
        if proc.isalive():
            proc.terminate(force=True)
        proc.close()
