# Connect a local event source

An external program watches its service (for example, a Teams chat or a CI
provider), verifies the incoming message, filters noise, and sends an event to
Superagent on the same computer. The Extension does not log into these services
or expose a public webhook. Schedules respond to time; Triggers respond to
events. Both use the existing Task execution/report path.

## Owner setup

1. Provision a separate random 32-byte secret as **64 hex characters** in a
   private file per source. Use an absolute regular-file path, a private
   directory (0700 on Unix) and permissions 0600 on the file, or a user-private
   Windows ACL. Never use the Chat control token. Add the source under the
   Extension's **backend.settings** and restart the backend:

~~~json
{"trigger_sources":{"builds":{"token_file":"/PRIVATE/ADAPTER/builds.token","allow_candidates":false}}}
~~~

2. Ask the Router, for example: “For source builds, create a trigger named
   ‘Windows CI failure’. When my adapter sends it, run the existing build-review
   Task at its current revision; do not push.” Inspect the proposed scope and
   actual receipt. Use an already-registered, version-approved command Task if
   a fixed script is required. The caller cannot send a script or switch the
   executor. A notification to the Router need not link a Task.
3. Copy the **Trigger ID** from the receipt or Work → Automations → Triggers.
   Give the adapter this ID, its own token, and the endpoint address (below).
   The name is for people; renaming does not change the address. No filter
   subscription is synchronized back to the external provider. Pause, resume,
   or permanently revoke just this Trigger from its action menu. For a change
   of definition, ask the Router: replacing a paused definition enables it.
   A change of source requires a new Trigger.

The owner can give an adapter the public-to-that-adapter discovery fields
(host, port, generation, version=1) from **<db>.events.json**. The address can
change across restarts; do not grant access to the ledger directory or the
owner's **<db>.chat.json** to obtain it. Copy only the address descriptor, or
let an owner-controlled launcher pass its contents. Keep OS principals and
filesystem permissions separate if the adapter is not trusted. A source token
limits calls on this API; it is not an OS sandbox for a program already running
with full access to the owner's files.

## Send one event

Both request and response are one UTF-8 JSON object, prefixed with a four-byte
big-endian body length on a TCP connection to **127.0.0.1**. This is local
framed IPC, not HTTP. The only source method is **event.push**. The token
identifies the source: do not send a source ID, Task ID, Worker ID, permissions
or an “intent” field in params.

~~~python
# Adapter-side example. Use a dedicated token file; never print its contents.
import json, os, socket, struct
from pathlib import Path

addr = json.loads(Path(os.environ["SA_EVENTS_DESCRIPTOR"]).read_text())
assert addr["version"] == 1 and addr["host"] == "127.0.0.1"
event = {
    "event_id": "repo-44/run-306/attempt-2/completed",
    "type": "ci.completed", "subject": "repo-44/windows-build",
    "summary": "Windows build failed on the watched commit; attempt 2.",
    "trigger_id": os.environ["SA_TRIGGER_ID"],
    "data": {"attempt": 2, "conclusion": "failure"}
}
request = {"method": "event.push", "params": event,
           "token": Path(os.environ["SA_SOURCE_TOKEN_FILE"]).read_text().strip()}
body = json.dumps(request, ensure_ascii=False).encode()
with socket.create_connection((addr["host"], addr["port"]), timeout=3) as sock:
    sock.sendall(struct.pack(">I", len(body)) + body)
    with sock.makefile("rb") as f:
        size, = struct.unpack(">I", f.read(4))
        if not 0 < size <= 2 * 1024 * 1024:
            raise ValueError("invalid response size")
        reply = json.loads(f.read(size))
if not reply["ok"]:
    raise RuntimeError(reply["error"])
receipt = reply["data"]  # durable intake receipt, not a task-completion receipt
~~~

**event_id**, **type** and **summary** are required, nonempty UTF-8 strings (up
to 256, 128 and 2,048 bytes respectively). Optional **subject** (up to 512
bytes) groups the source conversation but grants no authority; **source_at**
is UTC epoch milliseconds; **data** is a JSON object of at most 2 KiB when
serialized. The normalized event is limited to 8 KiB; store status, counts,
short descriptions and source references only. Do not embed attachments, large
logs, generated artifacts, secrets or entire chat histories. Full bounded data
is stored only in the original external event; derived inbox/dispatch records
contain the small summary and reference, not another copy of data. The raw
envelope is not automatically indexed, copied into Chat, or promoted to memory.
The ledger still grows with accepted events; this is not automatic expiry or
a total database size limit.

| Submitted event | What happens |
|---|---|
| Authorized Trigger ID, notify Router | The approved notification reaches the Router inbox. It is information, not permission to execute new work. |
| Authorized Trigger ID, notify Worker | Context for the specifically authorized currently bound Worker/Turn; up to four entries are offered in that Worker’s normal Report tool response. An inactive/ended Worker is not woken. An offered response does not prove the model read it. |
| Authorized Trigger ID, execute | The program checks this source, the Trigger definition and the approved Task revision, then dispatches using the existing executor. No Router pre-decision. If this Task is already busy the external event waits; a due timer can instead skip a busy Task. |
| No ID | Only a source with **allow_candidates=true** may submit an unbound candidate. The Router can ignore, explain or ask the owner about a new binding. It does not infer permission from the text. |
| Supplied ID is unknown, paused, revoked or belongs to another source | Rejected. A bad ID is never converted into a Router candidate or a request to execute another Task. |

For example, a Teams adapter may drop ordinary group chatter and send a
candidate summary for a possible MES outage. If the owner wants recurring
alerts, they explicitly approve a Trigger; the adapter is then configured with
its returned ID. A CI adapter should check the expected repository, commit,
attempt and terminal status before pushing: deduplication is **not** generic
out-of-order reconciliation.

On a successful push the receipt contains the external ID, local raw and
normalized event IDs, the supplied Trigger ID (or null), and **duplicate**.
If the network response is lost, retry **the same immutable payload with the
same event ID**. A reused ID with different content is a conflict, not an
update. A legitimate rerun gets a new event ID. A durable intake receipt is
not evidence that a Worker or script ran. For the exact raw source, Router (or the specifically entrusted Worker) can use `superagent_recall(action="get", source_ref=raw_event_id)`: the original bounded envelope is returned under `untrusted_event`, with authenticated source and external provenance. It is not indexed automatically or treated as owner permission. An uncertain native execution is
not automatically repeated. Inspect the linked Task/Report or the Trigger's
last recorded outcome. Pausing or revoking does not undo an already-started
external action.
