"""Independent read-only audit of actual native steer evidence.

Does not import the inference/pressure fixture or its expected-answer manifest.
Text checks are limited to the numeric and scope facts actually in the request.
No real model score is inferred from scripted responses.
"""
import argparse
import collections
import json
import math
import statistics
from pathlib import Path


def stats(xs):
    xs = sorted(xs)
    if not xs:
        return {"n": 0}
    n = len(xs)
    return dict(n=n, min=round(xs[0], 3), p50=round(statistics.median(xs), 3),
                p95=round(xs[math.ceil(.95*n)-1], 3), p99=round(xs[math.ceil(.99*n)-1], 3),
                max=round(xs[-1], 3))


def stock_or_boundary(path, kind):
    value = json.loads(path.read_text())
    boundary = kind == "boundary"
    records = value["observations" if boundary else "raw_messages"]
    normalized = []
    for row in records:
        a = row["actual_accepted_event" if boundary else "accepted_event"]
        b = row["actual_bound_event" if boundary else "bound_event"]
        c = row["model_input_context" if boundary else "input_context"]
        mid = row["message_id" if boundary else "ack_message_id"]
        x, y = a["data"], b["data"]
        assert a["kind"] == "message.accepted" and b["kind"] == "message.bound"
        assert a["message_id"] == b["message_id"] == c["message_id"] == mid
        assert a["session_id"] == b["session_id"] and b["turn_id"]
        assert x["text"] == y["text"] and x["source"] == y["source"] == c["source"]
        assert x["in_reply_to"] == y["in_reply_to"] == c.get("in_reply_to") == row["in_reply_to"]
        assert x["mode"] == y["mode"] == c["mode"] == "steer"
        assert x["queue"] == y["queue"] and x["order"] == y["order"]
        r = dict(id=mid, src=x["source"]["source"]["session_id"], dst=a["session_id"],
                 relation=x["source"]["relation"], reply=row["in_reply_to"],
                 token=row.get("token", row.get("text")), order=x["order"],
                 position=y["history_position"], queue=x["queue"], inc=a["host_incarnation"])
        if boundary:
            assert x["text"] == f"WIRE[{row['token']}]" and row["source"] == x["source"]
            assert row["bound_turn"] == b["turn_id"] and row["accepted_order"] == x["order"]
            r.update(sent=row["issued_ms"], accepted=row["accepted_seen_ms"],
                     ack=row["sender_ack_model_ms"], observed=row["recipient_model_ms"])
        else:
            assert row["text"] == x["text"] and row["native_ack"]["message_id"] == row["input_id"] == mid
            assert row["native_ack"]["session_id"] == row["destination_session_id"] == r["dst"]
            assert row["native_ack"]["result"]["delivery"] == "accepted" and row["source_session_id"] == r["src"]
            r.update(sent=row["requested_at_ns"]/1e6, accepted=row["accepted_observed_at_ns"]/1e6,
                     ack=row["ack_at_ns"]/1e6, observed=row["provider_input_at_ns"]/1e6,
                     sender=row["sender"], recipient=row["recipient"], round=row["round"], kind=row["kind"])
        normalized.append(r)
    return normalized, {}


def single(mapping, key):
    value = mapping[key]
    if isinstance(value, list):
        assert len(value) == 1, (key, len(value))
        return value[0]
    return value


def scale(path):
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    normalized, missing_observer, denied, incomplete = [], [], [], []
    for row in rows:
        if row.get("negative"):
            assert row["receipt"].get("result", {}).get("delivery") != "accepted"
            denied.append(row["marker"])
            continue
        # Do not erase failed or incomplete attempts. The core denominator
        # below is explicitly only fully observed messages, and this separate
        # list identifies every attempted send not shown to reach a model.
        required = ("message_id", "model_input_context", "model_input_ns", "observed_native_message_id")
        if not all(key in row for key in required):
            incomplete.append(dict(marker=row["marker"], native_accepted=(row.get("receipt", {}).get("result", {}).get("delivery") == "accepted")))
            continue
        a, b = (single(row["native_log"], key) for key in ("session.input_accepted", "session.input_bound"))
        c = row["model_input_context"]
        x, y = a["attributes"], b["attributes"]
        mid = row["message_id"]
        assert mid == a["message_id"] == b["message_id"] == c["message_id"] == row["observed_native_message_id"] == row["receipt"]["message_id"]
        assert a["session_id"] == b["session_id"] == row["target_session_id"] == row["receipt"]["session_id"] and b["turn_id"]
        assert x["origin_session_id"] == y["origin_session_id"] == c["source"]["source"]["session_id"] == row["source_session_id"]
        assert a.get("in_reply_to") == b.get("in_reply_to") == c.get("in_reply_to") == row["in_reply_to"]
        assert x["mode"] == y["mode"] == c["mode"] == "steer"
        assert x["queue"] == y["queue"] == row["receipt"]["result"]["queue"]
        assert row["receipt"]["result"]["delivery"] == "accepted" and row["body"] == row["received_body"]
        from datetime import datetime
        accepted = datetime.fromisoformat(a["timestamp"].replace("Z", "+00:00")).timestamp()*1000
        valid = row.get("native_event_observations", {})
        if set(valid) != {"message.accepted", "message.bound"}:
            missing_observer.append(row["marker"])
        else:
            for kind in ("message.accepted", "message.bound"):
                event = single(valid, kind)["frame"]["params"]["event"]
                assert event["message_id"] == mid and event["session_id"] == row["target_session_id"]
                assert event["data"]["source"] == c["source"] and event["data"]["mode"] == "steer"
                assert event["data"]["in_reply_to"] == row["in_reply_to"]
                assert event["data"]["text"] == f"COORD[{row['marker']}]\n{row['body']}"
        normalized.append(dict(id=mid, src=row["source_session_id"], dst=row["target_session_id"],
                               relation=c["source"]["relation"], reply=row["in_reply_to"], token=row["marker"],
                               order=x["order"], position=row["appearance_order"], queue=x["queue"], inc=a["host_incarnation"],
                               sent=row["model_emit_ns"]/1e6, accepted=accepted,
                               ack=row["receipt_seen_ns"]/1e6, observed=row["model_input_ns"]/1e6,
                               body=row["body"], episode=row["episode"], src_role=row["src"], dst_role=row["dst"]))
    return normalized, dict(observer_missing=missing_observer, denied_attempts=denied, incomplete_attempts=incomplete, all_attempts=len(rows))


def content_ok(request, reply):
    """Read requested facts, not the fixture's expected reply string."""
    fields = request.split("；")
    subject = fields[0].removeprefix("核对对象 ")
    planned, verified, blocked = (int(fields[i].split()[-1]) for i in (1, 2, 3))
    limit = fields[4].removeprefix("约束 ").split("。")[0]
    return (subject in reply and f"尚余 {planned-verified} 项" in reply
            and f"{blocked} 项阻塞" in reply and limit in reply and "未宣称完成" in reply)


def audit(records, kind):
    ids = {r["id"]: r for r in records}
    assert len(ids) == len(records), "duplicate native message ID"
    requests = [r for r in records if not r["reply"]]
    responses = [r for r in records if r["reply"]]
    matched, failed_text, roundtrip = [], [], []
    for r in responses:
        p = ids[r["reply"]]
        assert (p["dst"], p["src"]) == (r["src"], r["dst"]) and not p["reply"]
        if kind == "boundary":
            assert r["token"] == "R:" + p["token"][2:]
        elif kind == "stock":
            assert p["round"] == r["round"] and (p["sender"], p["recipient"]) == (r["recipient"], r["sender"])
            assert p["kind"] == "request" and r["kind"] == "reply"
        elif not content_ok(p["body"], r["body"]):
            failed_text.append(r["token"])
        matched.append(p["id"])
        roundtrip.append(r["observed"]-p["sent"])
    assert len(set(matched)) == len(responses), "duplicate reply native ID"
    groups = collections.defaultdict(list)
    for r in records:
        groups[(r["inc"], r["dst"], r["queue"])].append(r)
    inversions = []
    for group in groups.values():
        group.sort(key=lambda r:r["order"])
        positions = [r["position"] for r in group]
        if positions != sorted(positions) or len(set(positions)) != len(positions):
            inversions.append([r["token"] for r in group])
    return dict(core_correlated=len(records), requests=len(requests), replies=len(responses),
                unmatched=[r["token"] for r in requests if r["id"] not in matched],
                scripted_text_checks=len(responses) if kind == "scale" else 0,
                scripted_text_errors=failed_text, queue_counts=dict(collections.Counter(r["queue"] for r in records)),
                relations=dict(collections.Counter(r["relation"] for r in records)),
                same_recipient_queue_groups=len(groups), order_inversions=inversions,
                issued_to_accepted_ms=stats([r["accepted"]-r["sent"] for r in records]),
                issued_to_ack_observed_ms=stats([r["ack"]-r["sent"] for r in records]),
                issued_to_recipient_model_ms=stats([r["observed"]-r["sent"] for r in records]),
                request_to_reply_model_ms=stats(roundtrip),
                recipient_input_before_sender_observed_ack=sum(r["observed"] < r["ack"] for r in records))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["stock", "boundary", "scale"])
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    rows, more = scale(args.trace) if args.kind == "scale" else stock_or_boundary(args.trace, args.kind)
    print(json.dumps(audit(rows, args.kind) | more, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
