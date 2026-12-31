"""Native MiniCore Host + extension. Embeddings are deliberately synthetic, delayed
384D vectors; this checks authorization, revision races and cache recovery, not recall quality.
Only isolated synthetic fixture data. No remote inference.
"""
import argparse
import hashlib
import json
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

from native_host import prepare, native, call, uid, wait_for, write_json


def exercise(args, base):
    db = prepare(args.host, args.extension, args.stock, base)
    config_path = base / "config/extensions.json"
    config = json.loads(config_path.read_text())
    settings = config["extensions"]["superagent"]["backend"]["settings"]
    stamp = int(time.time() * 1000)
    with native(args.host, base):
        wait_for(lambda: call(db, "status", {})["host_ready"])
    # Construct pre-existing synthetic history while the Host is offline.
    with sqlite3.connect(db) as c:
        originals = [
            ("e-original", "synthetic archived evidence, cost 40", "owner"),
            ("e-old", "synthetic old note cost 20", "owner"),
            ("e-new", "synthetic replacement note cost 30", "owner"),
            ("e-forget", "synthetic forgotten note token apple", "owner"),
            ("e-forget-order", "synthetic explicit forget", "owner"),
            ("e-private", "synthetic work-only document", "work"),
        ]
        for key, body, scope in originals:
            c.execute(
                """INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
                VALUES(?,'main','user','user_message',?,?,'fixture',?,'handled')""",
                (key, body, scope, stamp),
            )
        c.execute(
            """INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,received_at,state)
            VALUES('e-derived','main','reply','answer','synthetic answer cost 40',?,'owner','fixture',?,'handled')""",
            (json.dumps({"evidence_refs": [{"source_ref": "e-original"}]}), stamp),
        )
    with native(args.host, base):
        wait_for(lambda: call(db, "status", {})["host_ready"])
        for key, source, value in [
            ("fake-cost", "e-old", "cost 20"),
            ("fake-forget", "e-forget", "token apple"),
        ]:
            call(db, "memory_change", dict(
                action="put", key=key, category="fact", scope="owner", expected_revision=0,
                operation_id=uid(), value=value, source_event_id=source))
    encoder = base / "encoder.py"
    log, release = base / "frames.jsonl", base / "release"
    encoder.write_text('''import sys,json,time,pathlib
p=pathlib.Path(sys.argv[1])
dim=int(sys.argv[2])
for line in sys.stdin:
    req=json.loads(line)
    with (p/'frames.jsonl').open('a') as f:
        f.write(json.dumps(req)+'\\n')
    if req['kind']=='passage':
        start=time.monotonic()
        while not (p/'release').exists():
            if time.monotonic()-start>20:sys.exit(2)
            time.sleep(.02)
    print(json.dumps({'vectors':[[1]+[0]*(dim-1) for _ in req['texts']]}),flush=True)
''')

    def set_encoder(model, scopes, dim=384):
        settings["semantic_recall"] = dict(
            command=sys.executable, args=["-B", str(encoder), str(base), str(dim)],
            model_id=model, scopes=scopes)
        write_json(config_path, config)

    def sql(query, params=()):
        with sqlite3.connect(db) as conn:
            return conn.execute(query, params).fetchall()

    def frames():
        return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []

    def query_frames():
        return sum(frame["kind"] == "query" for frame in frames())

    def error(action):
        try:
            action()
        except ValueError as e:
            return str(e)
        raise AssertionError("invalid operation unexpectedly succeeded")

    results = {}
    set_encoder("synthetic-A", ["owner"])
    with native(args.host, base):
        wait_for(lambda: call(db, "status", {})["host_ready"])
        first = wait_for(frames)[0]
        assert first["kind"] == "passage"
        assert all(any(term in text for text in first["texts"])
                   for term in ("cost 40", "cost 20", "token apple")), first
        assert not any("work-only" in text for text in first["texts"])
        # Foreground verifies actual server operations while the encoder cannot complete.
        start = time.monotonic()
        call(db, "memory_change", dict(
            action="put", key="fake-cost", category="fact", scope="owner", expected_revision=1,
            operation_id=uid(), value="cost 30", source_event_id="e-new"))
        call(db, "memory_change", dict(
            action="forget", key="fake-forget", scope="owner", expected_revision=1,
            operation_id=uid(), source_event_id="e-forget-order"))
        preview = call(db, "event_delete_preview", dict(event_id="e-original"))
        call(db, "event_delete", dict(event_id="e-original", preview_token=preview["preview_token"], operation_id=uid()))
        results["foreground_mutations_ms"] = round((time.monotonic() - start) * 1000, 2)
        release.touch()
        wait_for(lambda: call(db, "status", {})["semantic_recall"]["state"] == "scan_complete", timeout=20)
        bad = {"e-original", "e-derived", "e-old", "e-forget",
               json.dumps(["memory", "owner", "fake-forget"], separators=(",", ":"))}

        def assert_no_old_vectors():
            records = sql("SELECT ref,provenance FROM k_vectors ORDER BY ref")
            assert not bad.intersection(value for row in records for value in row), records
            assert all(row == ("e-new",) for row in sql("SELECT provenance FROM k_vectors WHERE kind='memory'"))
        assert_no_old_vectors()
        for ref in ("e-original", "e-derived"):
            error(lambda: call(db, "memory_page", dict(source_ref=ref, history=True)))
        results["late_old_vectors_absent"] = True
        results["deleted_and_derivative_history_rejected"] = True

        results["scope_gates"] = []
        for selector in ({"scope": "work"}, {"scopes": ["work"]}, {"scopes": ["owner", "work"]}):
            prior = query_frames()
            failure = error(lambda: call(db, "search", dict(
                query="synthetic disallowed scope query", search_mode="hybrid", limit=10, **selector)))
            assert query_frames() == prior
            assert "not authorized" in failure, failure
            results["scope_gates"].append(dict(selector=selector, encoder_called=False, error=failure))

        prior = query_frames()
        selected = call(db, "search", dict(query="synthetic logged recall", search_mode="hybrid", limit=10))
        assert query_frames() > prior
        assert all(r["scope"] == "owner" and r["source_ref"] not in bad for r in selected["items"])
        assert selected["items"]
        results["default_scope_restricted"] = True

        # Corrections need not be embedded synchronously. After the bounded rescan,
        # the new value must be indexed without ever restoring forbidden old records.
        wait_for(lambda: sql("SELECT provenance FROM k_vectors WHERE kind='memory'") == [("e-new",)], timeout=44)
        assert_no_old_vectors()
        results["current_value_eventually_indexed"] = True

    set_encoder("synthetic-B", ["work"])
    with native(args.host, base):
        wait_for(lambda: call(db, "status", {})["host_ready"])
        wait_for(lambda: call(db, "status", {})["semantic_recall"]["state"] == "scan_complete")
        assert sql("SELECT model,scope,ref FROM k_vectors") == [("synthetic-B", "work", "e-private")]
        results["restart_discards_prior_model_and_scope"] = True

    set_encoder("synthetic-C", ["owner"], 383)
    with native(args.host, base):
        wait_for(lambda: call(db, "status", {})["host_ready"])
        wait_for(lambda: call(db, "status", {})["semantic_recall"]["state"] == "error")
        assert sql("SELECT count(*) FROM k_vectors") == [(0,)]
        failure = error(lambda: call(db, "search", dict(query="cost", search_mode="hybrid", scope="owner")))
        assert "invalid embedding dimensions" in failure, failure
        results["bad_dimensions_error"] = failure
        results["bad_dimensions_index_rows"] = 0
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("host", "stock", "extension"):
        parser.add_argument("--" + name, required=True, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sa-recall-grill-") as tmp:
        result = exercise(args, Path(tmp))
    result.update(
        host_sha256=hashlib.file_digest(args.host.open("rb"), "sha256").hexdigest(),
        extension_sha256=hashlib.file_digest(args.extension.open("rb"), "sha256").hexdigest(),
        inference="deliberately delayed synthetic vectors; no semantic quality score",
        baseline_explicit_unauthorized_scope_observation="Pre-fix 1831667: both explicit selectors sent one query to the encoder",
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
