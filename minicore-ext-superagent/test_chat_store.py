import concurrent.futures
import json
import os
from pathlib import Path
import socket
import struct
import tempfile
import unittest
import uuid

from chat_store import ChatStore, ChatClient, ChatIPC, FRAME_MAX, _send, _recv
from store import Store


def context(turn="turn-one", call="call-one", session="router"):
    return dict(host_id="host",agent_id="router-agent",session_id=session,turn_id=turn,call_id=call)


class ChatStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.temp.name)/"project.db")
        self.store = Store(self.path)
        self.chat = ChatStore(self.store)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def submit(self,text):
        return self.chat.submit(uuid.uuid4().hex,text)

    def test_stable_submission_and_reopening(self):
        mid = uuid.uuid4()
        first = self.chat.submit(str(mid),"你好")
        self.assertEqual(self.chat.submit(mid.hex,"你好"),first)
        with self.assertRaises(ValueError):
            self.chat.submit(mid.hex,"different")
        with self.assertRaises(ValueError):
            self.chat.submit("not-a-uuid","wrong")
        self.store.close()
        self.store = Store(self.path)
        self.chat = ChatStore(self.store)
        self.assertEqual(self.chat.history()["items"],[first])
        self.assertEqual(self.chat.status()["pending"],1)

    def test_fifo_and_authority(self):
        rows = [self.submit(str(n)) for n in range(12)]
        c = context()
        first = self.chat.claim(c,4)
        self.assertEqual([r["id"] for r in first],[r["id"] for r in rows[:4]])
        self.assertEqual(self.chat.claim(c,2),first) # retry existing bounded batch
        self.assertEqual(self.chat.source(c,first[0]["id"])["chat_message_id"],first[0]["id"])
        with self.assertRaises(ValueError):
            self.chat.source(c,rows[-1]["id"])
        with self.assertRaises(ValueError):
            self.chat.source(context(turn="another"),first[0]["id"])
        with self.assertRaises(ValueError):
            self.chat.claim(context(turn="another"))
        with self.assertRaises(ValueError):
            self.chat.finish(c,first[0]["id"])
        self.chat.reply(context(call="ack-first"),first[0]["id"],"ok")
        self.chat.finish(c,first[0]["id"])
        self.assertEqual(self.chat.claim(c),first[1:])
        with self.assertRaises(ValueError):
            self.chat.source(c,first[0]["id"])
        for r in first[1:]:
            self.chat.reply(context(call="ack-"+r["id"]),r["id"],"ok")
            self.chat.finish(c,r["id"])
        self.assertEqual([r["id"] for r in self.chat.claim(c,4)],[r["id"] for r in rows[4:8]])

    def test_multiple_independent_replies_and_dedup(self):
        a,b = self.submit("task A"),self.submit("question B")
        c = context()
        self.chat.claim(c)
        mid = uuid.uuid4().hex
        first = self.chat.reply(c,a["id"],"ack A",kind="ack",reply_id=mid)
        self.assertEqual(self.chat.reply(c,a["id"],"ack A",kind="ack",reply_id=mid),first)
        with self.assertRaises(ValueError):
            self.chat.reply(c,b["id"],"changed")
        second = self.chat.reply(context(call="call-B"),b["id"],"answer B")
        self.chat.finish(c,a["id"])
        third = self.chat.reply(context(call="call-A2"),a["id"],"followup A")
        with self.assertRaises(ValueError):
            self.chat.reply(context(turn="different"),a["id"],"wrong turn")
        self.assertEqual(self.chat.reply(context(turn="different"),a["id"],"ack A",kind="ack",reply_id=mid),first)
        self.assertEqual([r["reply_to"] for r in self.chat.history()["items"] if r["direction"]=="reply"],
                         [a["id"],b["id"],a["id"]])
        self.assertEqual(len({first["id"],second["id"],third["id"]}),3)

    def test_report_reply_and_legacy_standalone(self):
        u = self.submit("Task A")
        self.chat.claim(context())
        self.chat.reply(context(),u["id"],"ack")
        self.chat.finish(context(),u["id"])
        rpt = self.chat.enqueue_report("r1","done",u["id"],"task-A")
        self.assertEqual(self.chat.enqueue_report("r1","done",u["id"],"task-A"),rpt)
        self.assertEqual(self.chat.history()["items"][0]["direction"],"user")
        c = context(turn="report-turn")
        self.assertEqual(self.chat.claim(c)[0]["id"],rpt["id"])
        with self.assertRaises(ValueError):
            self.chat.source(c,rpt["id"])
        with self.assertRaises(ValueError):
            self.chat.reply(c,u["id"],"answer",report_id="r1",task_id="task-B")
        reply = self.chat.reply(c,rpt["id"],"done",kind="result",report_id="r1",task_id="task-A")
        self.assertEqual(reply["reply_to"],u["id"])
        self.chat.finish(c,rpt["id"])
        old = self.chat.enqueue_report("r2","legacy done",None,"legacy-task")
        self.chat.claim(c)
        reply2 = self.chat.reply(context(turn="report-turn",call="two"),old["id"],"legacy done",
                                kind="result",report_id="r2",task_id="legacy-task")
        self.assertIsNone(reply2["reply_to"])
        self.assertEqual([r["direction"] for r in self.chat.history()["items"]],["user","reply","reply","reply"])

    def test_crash_does_not_replay_claimed(self):
        u1,u2 = self.submit("first"),self.submit("second")
        self.chat.claim(context(),1)
        r = self.chat.reply(context(),u1["id"],"already visible")
        self.store.close()
        self.store = Store(self.path)
        self.chat = ChatStore(self.store)
        self.assertEqual(self.chat.recover(),1)
        self.assertEqual(self.chat.get(u1["id"])["state"],"unknown")
        self.assertEqual(self.chat.get(r["id"])["text"],"already visible")
        c = context(turn="new")
        claim = self.chat.claim(c)
        self.assertEqual([x["id"] for x in claim],[u2["id"]])
        self.assertEqual(self.chat.claimed_turns("router"),["new"])
        self.assertEqual(self.chat.finish_turn(c),1)
        self.assertEqual(self.chat.status()["unknown"],2)
        self.assertEqual(self.chat.claim(c),[])

    def test_history_bounded_cursors(self):
        rows = [self.submit("row "+str(n)) for n in range(16)]
        tail = self.chat.history(limit=4)
        self.assertEqual(tail["items"],rows[-4:])
        self.assertTrue(tail["has_more"])
        prior = self.chat.history(before_seq=tail["items"][0]["seq"],limit=4)
        self.assertEqual(prior["items"],rows[-8:-4])
        forward = self.chat.history(after_seq=prior["items"][-1]["seq"],limit=4)
        self.assertEqual(forward["items"],tail["items"])
        self.assertFalse(forward["has_more"])
        with self.assertRaises(ValueError):
            self.chat.history(before_seq=1,after_seq=2)
        with self.assertRaises(ValueError):
            self.chat.history(limit=1000)
        for n in range(50):
            self.submit("\n"*32767+"x")
        bounded = self.chat.history(limit=50)
        self.assertTrue(bounded["has_more"])
        self.assertTrue(bounded["items"])
        self.assertLess(len(json.dumps(bounded).encode()),FRAME_MAX)

    def test_ipc_auth_visibility_and_concurrent_submits(self):
        wakeups = []
        srv = ChatIPC(self.chat,self.path,lambda:wakeups.append(1),lambda:{"router_state":"idle"})
        try:
            client = ChatClient(self.path)
            endpoint = json.loads(client.path.read_bytes())
            if os.name != "nt":
                self.assertEqual(client.path.stat().st_mode & 0o777,0o600)
            with socket.create_connection(("127.0.0.1",endpoint["port"]),timeout=2) as s:
                _send(s, {"token":"wrong","method":"status","params":{}})
                self.assertFalse(_recv(s)["ok"])
            with socket.create_connection(("127.0.0.1",endpoint["port"]),timeout=2) as s:
                _send(s, {"token":endpoint["token"],"method":"claim","params":{}})
                self.assertFalse(_recv(s)["ok"])
            with socket.create_connection(("127.0.0.1",endpoint["port"]),timeout=2) as s:
                s.sendall(struct.pack("!I",FRAME_MAX+1))
                self.assertFalse(_recv(s)["ok"])
            ids = [uuid.uuid4().hex for _ in range(100)]
            def send(mid):
                return ChatClient(self.path).submit(mid,"input:"+mid)
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                results = list(pool.map(send,ids))
            self.assertEqual(set(ids),{r["id"] for r in results})
            self.assertEqual(client.status()["pending"],100)
            self.assertEqual(client.status()["router_state"],"idle")
            self.assertEqual(len(wakeups),100)
            self.assertEqual(send(ids[0])["id"],ids[0])
            with self.assertRaises(ValueError):
                client.submit(ids[0],"edited")
            self.assertEqual(client.status()["pending"],100)
            self.assertEqual(client.history(limit=50)["has_more"],True)
        finally:
            srv.close()
        self.assertFalse(client.path.exists())


if __name__ == "__main__":
    unittest.main()
