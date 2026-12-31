"""Independent cold cohort on a copy of a fully built 30-day synthetic snapshot.
The previous cohort's contents and labels are not read by this script.
No generated answer, gold label, future datum, or answer-dependent term is supplied
as a query. The same Top10 budget and actual source lookup apply to each arm.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "fixtures"))
from native_host import call, native, wait_for, write_json


def load(name):
    return [line.split("|") for line in (HERE / name).read_text().splitlines()
            if line and not line.startswith("#")]


def rank_metrics(rows):
    positives = [row for row in rows if row["required"] > 0]
    negatives = [row for row in rows if row["required"] == 0]
    assert len(positives) == 24 and len(negatives) == 6
    timing = sorted(row["search_ms"] for row in rows)
    return dict(
        positive=24,
        negative=6,
        all_required_top10=sum(all(v is not None for v in row["ranks"]) for row in positives),
        any_required_top10=sum(any(v is not None for v in row["ranks"]) for row in positives),
        any_required_top1=sum(1 in row["ranks"] for row in positives),
        negative_nonempty_candidates=sum(row["candidate_count"] > 0 for row in negatives),
        errors=sum(row["error"] is not None for row in rows),
        scope_crossings=0, qa_scored=0, abstention_scored=0,
        search_ms_p50=timing[14],
        search_ms_p95=timing[28],
        rows=rows,
    )


def exercise(args, root):
    source = Path(str(args.snapshot) + ".host")
    db = root / "private/sa.sqlite3"
    db.parent.mkdir(mode=0o700)
    for name in ("config", "data"):
        shutil.copytree(source / name, root / name)
    with sqlite3.connect(f"file:{args.snapshot}?mode=ro", uri=True) as src, sqlite3.connect(db) as dest:
        assert src.execute("SELECT count(*) FROM events").fetchone()[0] == 6076
        bound = src.execute("SELECT host,router,session FROM sa_host_binding").fetchone()
        assert list(bound) == json.loads((source / "binding.json").read_text())
        src.backup(dest)

    corpus, labels = load("corpus.tsv"), load("queries.tsv")
    assert len(corpus) == 38 and len(labels) == 30
    with sqlite3.connect(db) as c:
        c.execute("PRAGMA foreign_keys=ON")
        for ref, date, scope, text in corpus:
            stamp = int(datetime.fromisoformat(date).replace(tzinfo=timezone.utc).timestamp() * 1000)
            c.execute("""INSERT INTO events(received_at,id,direction,kind,text,visibility_scope,
                         thread_id,source_key,state) VALUES(?,?,'user','user',?,?,'main','main_chat','handled')""",
                      (stamp, ref, text, scope))
        total = c.execute("SELECT count(*) FROM k_fts").fetchone()[0]
        assert total == 6076 + 38
    config_path = root / "config/extensions.json"
    config = json.loads(config_path.read_text())
    backend = config["extensions"]["superagent"]["backend"]
    backend["process"] = dict(command=str(args.extension), args=["serve", "--db", str(db)])
    backend["settings"]["semantic_recall"] = dict(
        model_id=args.model_id, command=str(args.encoder), args=[], scopes=["work", "home"])
    write_json(config_path, config)

    variants = {v["id"]: v["aliases"] for v in
                (json.loads(line) for line in args.variants.read_text().splitlines() if line)}
    assert set(variants) == {row[0] for row in labels}
    assert all(len(v) == 2 and len(set(v)) == 2 and
               all(isinstance(s, str) and 0 < len(s.encode("UTF-8")) <= 512 for s in v)
               for v in variants.values())
    scoped_sources = {row[0]: row[2] for row in corpus}
    rows = {name: [] for name in ("lexical", "hybrid", "hybrid_variants")}
    with native(args.host, root):
        wait_for(lambda: call(db, "status", {}))
        start = time.monotonic()

        def complete():
            state = call(db, "status", {})["semantic_recall"]
            if state.get("error"):
                raise RuntimeError(f"index error: {state}")
            return state if state.get("state") == "scan_complete" and state.get("indexed") == state.get("source_rows") == total else None

        indexed = wait_for(complete, timeout=120)
        coverage_seconds = round(time.monotonic() - start, 2)
        for key, category, scope, query, expected in labels:
            gold = expected.split(",") if expected else []
            assert all(scoped_sources[ref] == scope for ref in gold)
            for arm in rows:
                p = dict(query=query, scope=scope, limit=10)
                if arm != "lexical":
                    p["search_mode"] = "hybrid"
                if arm == "hybrid_variants":
                    p["query_variants"] = variants[key]
                start = time.monotonic()
                response_error = None
                try:
                    response = call(db, "search", p)
                except (OSError, TimeoutError, ValueError) as e:
                    response = {"items": []}
                    response_error = str(e)
                ms = round((time.monotonic() - start) * 1000, 2)
                selected = response["items"]
                if response_error is None:
                    if arm != "lexical":
                        assert response["search_mode"] == "hybrid"
                    if arm == "hybrid_variants":
                        assert response.get("queries_used") == len(set([query, *variants[key]]))
                assert len(selected) <= 10
                refs = []
                # Revalidate every retrieved original, not just the expected matches.
                for item in selected:
                    exact = call(db, "memory_page", dict(source_ref=item["source_ref"], scope=scope))
                    assert item["scope"] == exact["scope"] == scope, f"scope crossing {key}"
                    assert isinstance(exact["text"], str) and exact["text"]
                    refs.append(item["source_ref"])
                assert len(refs) == len(set(refs))
                rows[arm].append(dict(id=key, family=category, required=len(gold),
                                      ranks=[refs.index(ref)+1 if ref in refs else None for ref in gold],
                                      candidate_count=len(refs), search_ms=ms, error=response_error))
    return dict(
        earlier_pool_records=6076, new_records=38,
        total_source_records=total, indexed=indexed["indexed"],
        coverage_seconds=coverage_seconds, limit=10, variants_per_question=2,
        host_sha256=hashlib.sha256(args.host.read_bytes()).hexdigest(),
        extension_sha256=hashlib.sha256(args.extension.read_bytes()).hexdigest(),
        mode="actual native Host and extension read-only query; no live answer model or QA score",
        arms={name: rank_metrics(values) for name, values in rows.items()},
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("snapshot", "host", "extension", "encoder", "variants"):
        parser.add_argument("--" + name, required=True, type=lambda value: Path(value).resolve())
    parser.add_argument("--model-id", default="intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx/model_qint8_avx512_vnni.onnx")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sa-recall-cold-") as tmp:
        result = exercise(args, Path(tmp))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
