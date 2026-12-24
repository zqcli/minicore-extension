import tempfile
import threading
import unittest
import uuid
from pathlib import Path

from chat_store import ChatStore
from chat_recall import ChatRecall
from store import Store


class ChatRecallTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.tmp.name)/"ledger.sqlite3")
        self.store = Store(self.path)
        self.chat = ChatStore(self.store)
        self.recall = ChatRecall(self.chat)
        self.cancel = threading.Event()
        self.ctx = {"session_id":"router","turn_id":"search","call_id":"search-call"}

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def pair(self, question, answer, at):
        mid = uuid.uuid4().hex
        turn = {"session_id":"router","turn_id":mid,"call_id":mid}
        self.chat.submit(mid,question)
        self.chat.claim(turn)
        reply = self.chat.reply(turn,mid,answer)
        self.chat.finish(turn,mid)
        with self.store.tx():
            self.store.db.execute("UPDATE chat_messages SET created_at=? WHERE id IN (?,?)",(at,mid,reply["id"]))
        return mid,reply["id"]

    def run_query(self, **args):
        return self.recall.run(self.ctx,{"action":"search",**args},self.cancel)

    def test_pairs_late_reports_reopen_and_literal_scope(self):
        a,ar=self.pair("北馆取门卡","北馆编号B-123",1000)
        b,br=self.pair("南馆取门卡","南馆编号S-456",2000)
        found=self.run_query(query="门卡",require=["北馆"])
        self.assertEqual([x["message_id"] for x in found["items"]],[a])
        self.assertIn("B-123",found["items"][0]["assistant"])
        # A late completion notification can publish another answer for the old message.
        self.chat.enqueue_report("report-a","完成核验",a,"task-a")
        c={"session_id":"router","turn_id":"late","call_id":"late-reply"}
        self.chat.claim(c)
        late=self.chat.reply(c,"report-report-a","现行编号 NEW-789",task_id="task-a",report_id="report-a")
        self.chat.finish(c,"report-report-a")
        with self.store.tx():
            self.store.db.execute("UPDATE chat_messages SET created_at=5000 WHERE id=?",(late["id"],))
        self.assertEqual(self.run_query(query="NEW-789")["items"][0]["message_id"],a)
        self.assertEqual(self.run_query(query="现行",since=4000,until=6000)["items"][0]["message_id"],a)
        exact=self.recall.run(self.ctx,{"action":"get","message_id":late["id"]},self.cancel)
        self.assertIn("现行编号 NEW-789",[r["text"] for r in exact["item"]["source_refs"]])
        self.assertFalse(self.run_query(query="完成核验")["items"]) # internal notice not public evidence
        self.store.close()
        self.store=Store(self.path);self.chat=ChatStore(self.store);self.recall=ChatRecall(self.chat)
        self.assertEqual(self.run_query(query="NEW-789")["items"][0]["message_id"],a)
        self.recall.run(self.ctx,{"action":"rebuild"},self.cancel)
        self.assertEqual(self.run_query(query="NEW-789")["items"][0]["message_id"],a)

    def test_current_turn_not_history_and_cursor(self):
        for i in range(4):
            self.pair("共同问题",f"编号 {i}",1000+i)
        first=self.run_query(query="共同问题",limit=1)
        self.assertTrue(first["next_cursor"])
        second=self.run_query(query="共同问题",limit=1,cursor=first["next_cursor"])
        self.assertNotEqual(first["items"][0]["message_id"],second["items"][0]["message_id"])
        self.chat.submit(uuid.uuid4().hex,"罕见当轮信息")
        current=self.chat.claim(self.ctx)[0]
        self.chat.reply(self.ctx,current["id"],"仅此回合")
        self.assertEqual(self.run_query(query="罕见当轮信息")["items"],[])
        with self.assertRaises(ValueError):
            self.run_query(query="共同问题",limit=1,cursor=first["next_cursor"])
        self.chat.finish(self.ctx,current["id"])
        self.assertEqual(self.run_query(query="罕见当轮信息")["items"],[])
        self.ctx["turn_id"]="next"
        self.assertEqual(self.run_query(query="罕见当轮信息")["items"][0]["message_id"],current["id"])

    def test_standalone_reply_and_cancel(self):
        self.chat.enqueue_report("old","遗留任务内部消息",None,"task")
        c={"session_id":"router","turn_id":"r","call_id":"r"}
        self.chat.claim(c)
        reply=self.chat.reply(c,"report-old","legacy 旧案完成",task_id="task",report_id="old")
        self.chat.finish(c,"report-old")
        self.assertEqual(self.run_query(query="旧案完成")["items"][0]["message_id"],reply["id"])
        self.cancel.set()
        with self.assertRaises(ValueError):
            self.run_query(query="旧案")


if __name__=="__main__":
    unittest.main()
