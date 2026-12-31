"""Private fixture tool process. No filesystem, network or arbitrary ARE operations are exposed.

The only runtime operation reads the official simulated clock in the *already running*
world through the fixture’s authenticated loopback endpoint. Native Host tool approval and immutable delegated
identity are both required. This file is a test, never install it as a product plugin.
"""
import json
import socket
import sys

TOOL = "gaia_simulated_clock"


def serve(port, token, worker):
    for line in sys.stdin:
        msg = json.loads(line)
        if msg.get("method") == "ext.shutdown":
            return
        if "id" not in msg:
            continue
        reply = {"jsonrpc": "2.0", "id": msg["id"]}
        try:
            if msg["method"] == "ext.initialize":
                assert msg["params"]["ext_protocol_version"] == 4
                reply["result"] = {"ext_protocol_version": 4, "hooks": [], "commands": [], "tools": [{
                    "name": TOOL, "description": "Read the synthetic benchmark simulation clock.",
                    "input_schema": {"type": "object", "properties": {}, "additionalProperties": False}}]}
            elif msg["method"] == "tools.call":
                p = msg["params"]
                c = p["context"]
                if (p["name"] != TOOL or p["arguments"] != {} or c["agent_id"] != worker
                        or not all(c.get(k) for k in ("task_message_id", "session_id", "turn_id"))):
                    raise ValueError("only the bound delegated worker can read the simulation clock")
                with socket.create_connection(("127.0.0.1", int(port)), timeout=3) as s:
                    s.sendall((token+"\n").encode())
                    output = json.loads(s.makefile("rb").readline(2048))
                reply["result"] = {"status": "completed", "output": json.dumps(output)}
            else:
                raise ValueError("unsupported method")
        except (ValueError, KeyError, OSError, AssertionError) as err:
            reply["error"] = {"code": -32602, "message": str(err)}
        print(json.dumps(reply), flush=True)


if __name__ == "__main__":
    serve(*sys.argv[1:])
