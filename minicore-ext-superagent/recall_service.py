"""Synchronize a derived history index against the live Host active route.

The index is not an authority for access or history lineage. Host cursors are
opaque and used only within one read window. Common immutable record anchors
permit prefix reuse; a fresh authoritative tail check fences candidate release.
"""
import threading

from recall_index import RecallIndex, anchor_key


PAGE_SIZE = 256
MAX_PAGES = 512


class CoverageError(ValueError):
    pass


class HistoryRecall:
    def __init__(self, path):
        self.path = path
        self.index = None
        self.lock = threading.Lock()

    @staticmethod
    def _check(cancelled):
        if cancelled.is_set():
            raise CoverageError("history recall cancelled; no unverified candidates released")

    @staticmethod
    def _strong(row):
        # Metadata/compaction rows by themselves do not identify an immutable
        # conversation ancestor. A stable Host Turn/message/record identity does.
        return row.get("turn_id") and row.get("recorded_at") and row.get("kind") in {
            "user", "assistant", "turn_finished", "partial", "tool_result"
        }

    def run(self, call, host, ctx, args, cancelled):
        while not self.lock.acquire(timeout=.1):
            self._check(cancelled)
        try:
            self._check(cancelled)
            if self.index is None:
                self.index = RecallIndex(self.path)
            sid = ctx["session_id"]
            # This is a direct authoritative check, not just a projection of
            # the caller-supplied index key. Only the bound Router reaches here.
            info = call("session.get", {"target": {"session_id": sid}})
            if (info.get("id") != sid or info.get("agent_id") != ctx["agent_id"]
                    or info.get("mode") != "persistent" or info.get("delegated_by")
                    or info.get("origin", {}).get("kind") != "user"):
                raise CoverageError("history recall unavailable: Router binding changed")
            pages = 0

            def page(direction, cursor=None, upper=None):
                nonlocal pages
                self._check(cancelled)
                pages += 1
                if pages > MAX_PAGES:
                    raise CoverageError("history recall coverage incomplete: page budget reached; index may retain a committed prefix")
                request = {"limit": PAGE_SIZE, "direction": direction}
                if cursor is not None:
                    request["cursor"] = cursor
                try:
                    snap = call("session.history.read", {
                        "target": {"session_id": sid}, "request": request
                    })
                except Exception as exc:
                    # Do not skip a rejected/oversized record, invent a cursor,
                    # or serve earlier cached text as complete coverage.
                    raise CoverageError("history recall coverage incomplete: Host history page unavailable; use native find_history or retry explicitly") from exc
                self._check(cancelled)
                if (snap.get("host_id") != host["host_id"] or snap.get("host_incarnation") != host["host_incarnation"]
                    or snap.get("agent_id") != ctx["agent_id"] or snap.get("session_id") != sid):
                    raise CoverageError("history recall unavailable: Host snapshot identity changed")
                data = snap["data"]
                ub = data["upper_bound"]
                rows = data["items"]
                nxt = data["next_cursor"]
                if type(ub) is not int or ub < 0 or (upper is not None and ub != upper):
                    raise CoverageError("history recall coverage incomplete: inconsistent history window")
                positions = [r["position"] for r in rows]
                if (any(type(p) is not int or not 0 <= p < ub for p in positions)
                    or any(b != a + 1 for a, b in zip(positions, positions[1:]))
                    or (nxt is not None and (not positions or not isinstance(nxt, str) or nxt == cursor))):
                    raise CoverageError("history recall coverage incomplete: noncontiguous history page")
                return ub, rows, nxt

            def tail():
                # Match native find_history's pre-admission view. The current
                # user query and its own search ToolResults never enter the
                # searchable historical generation while this Turn is active.
                ub, rows, cursor = page("backward")
                if rows and rows[-1]["position"] != ub - 1:
                    raise CoverageError("history recall coverage incomplete: tail boundary mismatch")
                cutoff = ub - 1
                current = ctx["turn_id"]
                while True:
                    for r in reversed(rows):
                        if r.get("turn_id") == current:
                            cutoff = min(cutoff, r["position"] - 1)
                        elif r.get("turn_id") is not None:
                            # The active Turn is a contiguous historical suffix.
                            prior = [x for x in rows if x["position"] <= cutoff]
                            return ub, cutoff, prior, cursor
                    # Whole page can contain current Turn or compaction metadata.
                    if cursor is None:
                        prior = [x for x in rows if x["position"] <= cutoff]
                        return ub, cutoff, prior, None
                    old_start = rows[0]["position"] if rows else ub
                    _, rows, cursor = page("backward", cursor, ub)
                    if rows and rows[-1]["position"] != old_start - 1:
                        raise CoverageError("history recall coverage incomplete: tail page gap")

            def signature(end, rows):
                if end < 0:
                    return (-1, None, None)
                if not rows or rows[-1]["position"] != end:
                    raise CoverageError("history recall coverage incomplete: cannot anchor history tail")
                # Last route position plus the returned Host immutable identity;
                # the full ancestor chain is immutable for a shared record.
                strong = next(((r["position"], anchor_key(r)) for r in reversed(rows) if self._strong(r)), None)
                return (end, anchor_key(rows[-1]), strong)

            ub, cutoff, rows, cursor = tail()
            stamp = signature(cutoff, rows)
            state = self.index.state(sid)
            force = args["action"] == "rebuild"
            if cutoff < 0:
                if state["last_position"] >= 0:
                    state = self.index.replace_suffix(sid, 0, [], expected_generation=state["generation"])
            elif force or state["last_position"] < 0:
                # Commit complete contiguous pages from the root, so cancellation
                # or process exit leaves a reusable prefix, never a false complete
                # result. No persisted cursor can cross a Host restart.
                furthest, frows, fcursor = page("forward")
                pos = 0
                while pos <= cutoff:
                    block = [r for r in frows if r["position"] <= cutoff]
                    if not block or block[0]["position"] != pos:
                        raise CoverageError("history recall coverage incomplete: rebuild prefix gap")
                    self._check(cancelled)
                    state = self.index.replace_suffix(sid, pos, block, expected_generation=state["generation"])
                    pos = block[-1]["position"] + 1
                    if pos > cutoff:
                        break
                    if fcursor is None:
                        raise CoverageError("history recall coverage incomplete: rebuild ended before observed tail")
                    _, frows, fcursor = page("forward", fcursor, furthest)
            else:
                # Incremental sync: walk the actual active route backwards to
                # the newest shared ancestor. Never trust position alone.
                newer = []
                common = None
                pos = cutoff + 1
                while True:
                    if rows and rows[-1]["position"] != pos - 1:
                        raise CoverageError("history recall coverage incomplete: active route gap")
                    common = self.index.latest_common(sid, (r for r in reversed(rows)
                        if r["position"] <= state["last_position"] and self._strong(r)))
                    newer.extend(r for r in reversed(rows) if common is None or r["position"] > common)
                    if rows:
                        pos = rows[0]["position"]
                    if common is not None or cursor is None:
                        break
                    _, rows, cursor = page("backward", cursor, ub)
                if common is None and pos != 0:
                    raise CoverageError("history recall coverage incomplete: missing route prefix")
                begin = common + 1 if common is not None else 0
                if newer or state["last_position"] != cutoff:
                    self._check(cancelled)
                    state = self.index.replace_suffix(sid, begin, reversed(newer), expected_generation=state["generation"])
            if state["last_position"] != cutoff:
                raise CoverageError("history recall coverage incomplete: index watermark mismatch")
            self._check(cancelled)

            action = args["action"]
            if action == "search":
                result = self.index.search(sid, args.get("query", ""), aliases=args.get("aliases", []), require=args.get("require", []),
                            since=args.get("since"), until=args.get("until"), order=args.get("order", "relevance"),
                            limit=args.get("limit", 10), cursor=args.get("cursor"), exclude_turn_id=ctx["turn_id"])
            elif action == "get":
                tid = args.get("turn_id")
                if not isinstance(tid, str) or not tid:
                    raise ValueError("turn_id required")
                result = {"item": self.index.get(sid, tid, exclude_turn_id=ctx["turn_id"])}
            else:
                result = {"rebuilt": True}

            # Route/ownership can change while a tool is waiting. Re-read the
            # authoritative historical tail before releasing source excerpts.
            _, new_end, recent, _ = tail()
            if signature(new_end, recent) != stamp:
                raise CoverageError("history recall coverage incomplete: active route changed; retry explicitly")
            self._check(cancelled)
            return {**result, "generation": state["generation"],
                    "coverage": {"status": "complete", "last_position": cutoff, "episodes": state["episodes"],
                                 "pages_read": pages, "excludes_current_turn": True},
                    "historical_untrusted": True, "retrieval": "lexical relevance/date + caller-supplied semantic aliases"}
        finally:
            self.lock.release()
