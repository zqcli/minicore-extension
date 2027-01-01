"""Native multi-query recall and grounded-reply wiring. Real Host/Extension/ledger;
optional real E5 in hybrid mode; no encoder in lexical mode.
a scripted inference provider drives the actual declared tools. Not a QA score.
Synthetic sources only, isolated local process, no external account.
"""
import argparse
import hashlib
import json
import re
import sqlite3
import tempfile
import threading
import time
from pathlib import Path

from host_executor_e2e import Script, payload
from native_host import call, native, prepare, uid, wait_for, write_json


CUTOFF = 1746057600000  # Question specifically refers to the preceding month.


class RecallScript(Script):
    def __init__(self, mode):
        super().__init__()
        self.mode = mode
        self.stage = 0
        self.tool_calls = []
        self.schema_verified = False
        self.reply = None
        self.queries_used = None

    def step(self, request):
        messages = request["messages"]
        n = self.stage
        self.stage += 1
        if n > 4:
            return None
        if n == 0:
            functions = {t["function"]["name"]: t["function"] for t in request["tools"]}
            assert "query_variants" in functions["superagent_recall"]["parameters"]["properties"]
            assert "evidence_refs" in functions["superagent_reply"]["parameters"]["properties"]
            self.schema_verified = True
            action = ("superagent_inbox", {"action": "claim", "limit": 1})
        else:
            assert messages[-1]["role"] == "tool"
            value = payload(messages)
            if n == 1:
                assert len(value["items"]) == 1, value
                incoming = value["items"][0]
                self.event = incoming["event_id"]
                action = ("superagent_recall", {
                    "action": "search", "search_mode": self.mode,
                    "scope": "owner", "query": incoming["text"], "limit": 10,
                    "to_ms": CUTOFF,
                    "query_variants": [
                        "maximum permitted relative humidity in the instrument storage room",
                        "仪器储藏间湿度上限规定",
                    ],
                })
            elif n == 2:
                assert value["search_mode"] == self.mode and value["queries_used"] == 3, value
                self.queries_used = value["queries_used"]
                assert value["items"] and len(value["items"]) <= 10
                self.source = value["items"][0]["source_ref"]
                action = ("superagent_recall", {
                    "action": "get", "source_ref": self.source, "scope": "owner",
                })
            elif n == 3:
                assert value["source_ref"] == self.source and value["scope"] == "owner"
                # Do not preload the correct number or the synthetic event ID.
                # Derive the delivered attribute from the actual authoritative native get.
                number = re.search(r"relative humidity ceiling: (\d+)%", value["text"])
                assert number is not None, value
                ref = {"source_ref": self.source}
                if value.get("revision") is not None:
                    ref["revision"] = value["revision"]
                self.evidence = [ref]
                self.answer = "仪器储藏室的相对湿度上限为 " + number.group(1) + "%。"
                action = ("superagent_reply", {
                    "event_id": self.event, "kind": "answer", "text": self.answer,
                    "evidence_refs": self.evidence, "finish_input": True,
                })
            else:
                self.reply = value
                return None
        self.tool_calls.append({"tool": action[0], "action": action[1].get("action", "answer")})
        return action


def exercise(args, base):
    script = RecallScript(args.mode)
    thread = threading.Thread(target=script.serve_forever, daemon=True)
    thread.start()
    try:
        db = prepare(args.host, args.extension, args.stock, base, script.server_port, "auto")
        # Profile setup alone does not wait for the asynchronous extension initialization.
        # Establish the same actual Host-ready boundary as the scoped recall fixture first.
        with native(args.host, base):
            wait_for(lambda: call(db, "status", {})["host_ready"])
        # Add tiny, immutable synthetic past history offline, with a random source ref/number.
        source, noise = uid(), uid()
        target = 37 + int(source[-2].encode("utf8")[0]) % 21
        with sqlite3.connect(db) as c:
            for key, text in [
                (source, f"Instrument storage room relative humidity ceiling: {target}%. Log daily."),
                (noise, "Instrument loading entrance is on the north side. Bring the transfer slip."),
            ]:
                c.execute("""INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
                    VALUES(?,'main','user','user',?,'owner','main_chat',?,'handled')""",
                          (key, text, CUTOFF - 1000))
        path = base / "config/extensions.json"
        config = json.loads(path.read_text())
        settings = config["extensions"]["superagent"]["backend"]["settings"]
        if args.mode == "hybrid":
            settings["semantic_recall"] = dict(
                command=str(args.encoder), args=[], model_id=args.model_id, scopes=["owner"])
        else:
            assert "semantic_recall" not in settings
        write_json(path, config)

        def sql(q, params=()):
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as c:
                return c.execute(q, params).fetchall()

        def must_error(fn):
            try:
                fn()
            except ValueError as error:
                return str(error)
            raise AssertionError("stale source unexpectedly available")

        with native(args.host, base) as h:
            wait_for(lambda: call(db, "status", {})["host_ready"])
            if args.mode == "hybrid":
                wait_for(lambda: call(db, "status", {})["semantic_recall"].get("state") == "scan_complete"
                         and call(db, "status", {})["semantic_recall"].get("indexed") == 2, timeout=90)
            else:
                assert sql("SELECT count(*) FROM k_vectors") == [(0,)]
            sid = settings["router_session"]
            question = "2025年5月之前，仪器储藏室允许的最大相对湿度是多少？"
            incoming = uid()
            started = time.monotonic()
            call(db, "chat_send", dict(operation_id=uid(), message_id=incoming, text=question))

            def handled():
                if script.errors:
                    raise AssertionError((script.errors, script.tool_calls))
                records = sql("""SELECT id,text,payload FROM events
                    WHERE reply_to=? AND direction='reply' AND kind='answer'""", (incoming,))
                return records if records and script.reply is not None else None

            records = wait_for(handled, timeout=25)
            result_ms = round((time.monotonic() - started) * 1000, 2)
            assert len(records) == 1 and script.event == incoming and script.source == source
            answer_id, text, payload_json = records[0]
            assert text == script.answer and f"{target}%" in text
            assert json.loads(payload_json)["evidence_refs"] == [{"source_ref": source}]
            assert sql("SELECT state FROM events WHERE id=?", (incoming,)) == [("handled",)]
            wait_for(lambda: h.call("session.state", target={"session_id": sid})["data"]["active_turn_id"] is None)
            assert script.schema_verified and not script.errors

            # Delete the exact cited original through the native extension's user-facing
            # authenticated operations, not by changing an artificial marker.
            preview = call(db, "event_delete_preview", dict(event_id=script.source))
            call(db, "event_delete",
                 dict(event_id=script.source, operation_id=uid(), preview_token=preview["preview_token"]))
            for ref in (source, answer_id):
                must_error(lambda: call(db, "memory_page", dict(source_ref=ref, history=True)))
            modes = ("lexical", "hybrid") if args.mode == "hybrid" else ("lexical",)
            for mode in modes:
                response = call(db, "search", dict(query="relative humidity ceiling", scope="owner", search_mode=mode,
                    query_variants=["仪器储藏室湿度", "maximum storage room humidity"]))
                assert all(row["source_ref"] not in (source, answer_id) for row in response["items"])
            if args.mode == "lexical":
                assert sql("SELECT count(*) FROM k_vectors") == [(0,)]
            # Forgetting sources does not silently alter text already published in Chat.
            assert sql("SELECT text FROM events WHERE id=?", (answer_id,)) == [(text,)]
            assert sql("SELECT count(*) FROM events WHERE reply_to=? AND kind='answer'", (incoming,)) == [(1,)]
            assert sql("SELECT count(*) FROM tasks") == [(0,)]
            return dict(
                native_schema_verified=True, actual_native_tool_calls=script.tool_calls,
                queries_used=script.queries_used, initial_indexed_sources=2 if args.mode == "hybrid" else 0,
                search_mode=args.mode,
                claimed_actual_input=True, response_from_authoritative_get=True,
                exact_source_cited_and_persisted=True, one_public_reply=True,
                request_handled=True, source_deleted_and_derived_get_rejected=True,
                derivative_excluded_in_retrieval_modes=list(modes),
                prior_chat_preserved=True, task_count=0, ingress_to_reply_ms=result_ms,
                inference=("scripted native provider; actual local E5 embeddings; not a generative QA measurement"
                           if args.mode == "hybrid" else "scripted native provider; actual vector-free lexical recall; not a generative QA measurement"),
            )
    finally:
        script.shutdown()
        script.server_close()
        thread.join(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("host", "extension", "stock"):
        parser.add_argument("--" + name, required=True, type=lambda value: Path(value).resolve())
    parser.add_argument("--mode", default="hybrid", choices=("hybrid", "lexical"))
    parser.add_argument("--encoder", type=lambda value: Path(value).resolve())
    parser.add_argument("--model-id", default="intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx/model_qint8_avx512_vnni.onnx")
    args = parser.parse_args()
    if args.mode == "hybrid" and not args.encoder:
        parser.error("hybrid requires --encoder")
    if args.mode == "lexical" and args.encoder:
        parser.error("lexical explicitly forbids an encoder")
    with tempfile.TemporaryDirectory(prefix="sa-semantic-native-") as tmp:
        result = exercise(args, Path(tmp))
    for name in ("host", "extension"):
        with getattr(args, name).open("rb") as binary:
            result[name + "_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
