"""Chat presentation behavior and the actual durable local IPC path."""
import queue
import tempfile
import time
import unittest
from pathlib import Path

from chat_ui import Chat, ChatIO, Draft, sidebar_snapshot, message_rows, visual_rows
from chat_store import ChatStore, ChatIPC
from store import Store


class LocalQueue:
    def __init__(self):
        self.events,self.requests=queue.Queue(),queue.Queue()


def user(seq,ident,text,state="pending"):
    return {"id":ident,"seq":seq,"direction":"user","text":text,"state":state}


class UiTests(unittest.TestCase):
    def test_draft_unicode_cursor_and_newline(self):
        draft=Draft()
        self.assertTrue(draft.insert("中华hi\r\n第二行"))
        self.assertEqual(draft.text,"中华hi\n第二行")
        draft.cursor=2
        draft.backspace();draft.insert("国");draft.delete()
        self.assertEqual(draft.text,"中国i\n第二行")
        self.assertFalse(draft.insert("大"*32768))
        for line in draft.lines(4)[0]:
            from board import cells
            self.assertLessEqual(sum(map(cells,line)),4)

    def test_markdown_roles_verbatim_and_native_card_meta(self):
        rows=message_rows("# Summary\n- **Key:** `value`\n> Note\n```sh\n  git status\n```",30)
        self.assertIn(("Summary","heading"),rows[0][1])
        self.assertIn(("Key:","strong"),rows[1][1]);self.assertIn(("value","inline"),rows[1][1])
        self.assertTrue(any(("  git status","code") in spans for _,spans,_ in rows))
        user_rows=message_rows("# Literal **bold**\n  indented",40,True)
        self.assertEqual(user_rows[0][1],(("# Literal **bold**","user"),))
        self.assertEqual(user_rows[1][1],(("  indented","user"),))
        self.assertNotIn("\x1b","".join(t for spans,_ in visual_rows("\x1b[31m",40) for t,_ in spans))
        chat=Chat(LocalQueue());chat.merge([user(1,"abc","Short user message")])
        rows=chat.lines(80)
        self.assertEqual([line.role for line in rows],["user","user","user","gap"])
        self.assertIn("Queued",rows[1].meta)
        chat.merge([user(1,"abc","Short user message","handled")])
        self.assertNotIn("Handled",chat.lines(80)[1].meta)

    def test_multiline_cursor(self):
        draft=Draft();draft.insert("one\nsecond\n三")
        draft.vertical(-1);self.assertEqual(draft.cursor,5)
        draft.line_edge(True);self.assertEqual(draft.cursor,10)
        draft.line_edge();self.assertEqual(draft.cursor,4)
        draft.vertical(-1);self.assertEqual(draft.cursor,0)

    def test_pending_retry_preserves_id_and_separate_replies(self):
        io=LocalQueue(); chat=Chat(io)
        chat.draft.insert("第一条");chat.submit()
        chat.draft.insert("第二条");chat.submit()
        op,(a,text1)=io.requests.get_nowait(); _,(b,text2)=io.requests.get_nowait()
        self.assertNotEqual(a,b)
        io.events.put(("failed",("submit",a,"receipt lost")));chat.poll()
        chat.retry()
        self.assertEqual(io.requests.get_nowait(),("submit",(a,text1)))
        io.events.put(("sent",user(1,a,text1)));io.events.put(("sent",user(2,b,text2)))
        reply1={"id":"r1","seq":3,"direction":"reply","text":"First","kind":"ack","reply_to":a}
        reply2={"id":"r2","seq":4,"direction":"reply","text":"Second","kind":"answer","reply_to":a}
        chat.draft.insert("还在编辑")
        io.events.put(("new",{"items":[reply1,reply2],"has_more":False}));chat.poll()
        self.assertEqual(chat.draft.text,"还在编辑")
        self.assertFalse(chat.pending)
        lines=["".join(t for t,_ in line.spans)+line.meta for line in chat.lines(80)]
        self.assertEqual(sum("Reply to #"+a[:8] in line for line in lines),2)
        self.assertIn("First",lines);self.assertIn("Second",lines)
        self.assertTrue(chat.merge([dict(user(1,a,text1),state="handled")]))
        self.assertFalse(chat.merge([dict(user(1,a,text1),state="handled")]))

    def test_scroll_anchor_and_paged_history(self):
        io=LocalQueue();chat=Chat(io);chat.height=4;chat.more=True
        chat.merge([user(i,str(i),"Long older message "+str(i)) for i in range(10,20)])
        lines=chat.lines(40);chat.scroll(lines,-7);current=chat.anchor
        chat.merge([user(30,"new","Newest")])
        changed=chat.lines(40)
        self.assertEqual(changed[chat.top(changed,chat.height)][0],current)
        self.assertEqual(chat.unseen,1)
        chat.latest();self.assertIsNone(chat.anchor);self.assertEqual(chat.unseen,0)
        chat.scroll(changed,-7)
        chat.scroll(changed,-999)
        self.assertEqual(io.requests.get_nowait(),("older",(10,)))
        io.events.put(("older",{"items":[user(i,str(i),"Earlier") for i in range(1,10)],"has_more":False}))
        chat.poll()
        self.assertFalse(chat.more)
        self.assertIn(1,chat.rows)

    def test_real_ipc_durable_reopen_and_live_reply(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=str(Path(tmp)/"ledger.sqlite3");store=Store(path);ledger=ChatStore(store)
            ipc=ChatIPC(ledger,path,status_extra=lambda:{"router_context":{"used_tokens":900,"window_tokens":4096}})
            def wait(chat,predicate):
                deadline=time.monotonic()+6
                while time.monotonic()<deadline:
                    chat.poll()
                    if predicate():return
                    time.sleep(.03)
                self.fail("UI IPC did not reach expected state")
            try:
                io=ChatIO(path);chat=Chat(io)
                try:
                    chat.draft.insert("真实IPC输入");chat.submit()
                    wait(chat,lambda:len(chat.rows)==1 and not chat.pending)
                    first=next(iter(chat.rows.values()))
                    context={"session_id":"router","turn_id":"turn","call_id":"reply1"}
                    ledger.claim(context)
                    chat.draft.insert("草稿保留")
                    ledger.reply(context,first["id"],"真实回复",kind="answer")
                    ledger.finish(context,first["id"])
                    wait(chat,lambda:len(chat.rows)==2 and chat.connected)
                    self.assertEqual(chat.draft.text,"草稿保留")
                    self.assertEqual(chat.rows[2]["reply_to"],first["id"])
                    self.assertEqual(chat.status["router_context"]["used_tokens"],900)
                finally:io.close()
                io=ChatIO(path);reopened=Chat(io)
                try:
                    wait(reopened,lambda:len(reopened.rows)==2)
                    self.assertEqual(reopened.rows[2]["text"],"真实回复")
                finally:io.close()
                self.assertEqual(sidebar_snapshot(path)[:4],({},0,0,0))
            finally:ipc.close();store.close()

    def test_old_queued_status_updates_across_multiple_pages(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=str(Path(tmp)/"ledger.sqlite3");store=Store(path);ledger=ChatStore(store)
            ipc=ChatIPC(ledger,path);io=ChatIO(path);chat=Chat(io)
            try:
                for n in range(80):
                    chat.draft.insert(f"请求 {n}");chat.submit()
                deadline=time.monotonic()+8
                while time.monotonic()<deadline and (chat.pending or len(chat.rows)<80):
                    chat.poll();time.sleep(.02)
                self.assertEqual(len(chat.rows),80)
                self.assertFalse(chat.pending)
                ctx={"session_id":"router","turn_id":"batch"}
                for _ in range(2):
                    for row in ledger.claim(ctx,16):
                        ledger.reply(dict(ctx,call_id=str(row["seq"])),row["id"],"已处理",kind="answer")
                        ledger.finish(ctx,row["id"])
                deadline=time.monotonic()+5
                while time.monotonic()<deadline and chat.rows[1]["state"]!="handled":
                    chat.poll();time.sleep(.03)
                self.assertEqual(chat.rows[1]["state"],"handled")
                self.assertEqual(chat.rows[32]["state"],"handled")
            finally:io.close();ipc.close();store.close()

    def test_large_history_loads_only_pages_and_keeps_anchor(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=str(Path(tmp)/"ledger.sqlite3");store=Store(path);ledger=ChatStore(store)
            rows=[]
            for n in range(13500):
                ident=f"{2*n+1:032x}";reply=f"{2*n+2:032x}"
                rows.extend([(ident,"user",f"历史请求 {n}",None,"request",n,"handled"),(reply,"reply",f"历史回复 {n}",ident,"answer",n,"handled")])
            with store.tx():
                store.db.executemany("INSERT INTO chat_messages(id,direction,text,reply_to,kind,created_at,state) VALUES(?,?,?,?,?,?,?)",rows)
            ipc=ChatIPC(ledger,path);io=ChatIO(path);chat=Chat(io);chat.height=10
            def wait(pred):
                deadline=time.monotonic()+8
                while time.monotonic()<deadline:
                    chat.poll()
                    if pred():return
                    time.sleep(.03)
                self.fail("history page not received")
            try:
                wait(lambda:chat.connected and len(chat.rows)==50)
                self.assertEqual(min(chat.rows),26951);self.assertTrue(chat.more)
                view=chat.lines(74);chat.scroll(view,-999)
                anchor=chat.anchor
                wait(lambda:len(chat.rows)==100)
                self.assertEqual(chat.anchor,anchor);self.assertEqual(min(chat.rows),26901)
                u=ledger.submit("ffffffffffffffffffffffffffffffff","new active question")
                ctx={"session_id":"router","turn_id":"new","call_id":"reply"};ledger.claim(ctx)
                ledger.reply(ctx,u["id"],"new independent reply");ledger.finish(ctx,u["id"])
                wait(lambda:len(chat.rows)==102)
                self.assertEqual(chat.anchor,anchor);self.assertEqual(chat.unseen,2)
                self.assertEqual(chat.lines(36)[chat.top(chat.lines(36),chat.height)].key[0],anchor[0])
            finally:io.close();ipc.close();store.close()


if __name__=="__main__":unittest.main()
