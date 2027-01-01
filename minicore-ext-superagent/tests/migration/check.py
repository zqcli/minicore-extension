"""Actual CLI with pinned legacy DDL and uncheckpointed WAL, not a mock migration."""
import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile


def run(binary: Path):
    with tempfile.TemporaryDirectory(prefix="sa-migrate-") as root:
        root = Path(root)
        root.chmod(0o700)
        old = root / "old.db"
        new = root / "new.db"
        db = sqlite3.connect(old)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("PRAGMA foreign_keys=ON")
        db.executescript(Path(__file__).with_name('legacy_v2.sql').read_text())
        db.executescript('''
        INSERT INTO settings VALUES('schema_version','2');
        INSERT INTO tasks(id,title,goal,acceptance,scope,status,revision,created_at,updated_at,accepted_report_id)
          VALUES('T1','CI check','Test','["green"]','work','done',1,1,9,'R1'),('T2','Current job','Investigate','[]','personal','in_progress',2,1,9,NULL);
        INSERT INTO worker_sessions(id,host_id,project_scope,worker_key,worker_profile,session_id,lifecycle,created_at,updated_at)
          VALUES('W1','H','work','worker','A','S1','ready',1,1),('W2','H','personal','worker','A','S2','ready',1,1);
        INSERT INTO assignments(id,task_id,worker_session_id,host_session_id,worker_profile,status,source_user_message_id,created_at,updated_at)
          VALUES('A1','T1','W1','S1','A','ended','U1',1,9),('A2','T2','W2','S2','A','active','U2',1,9);
        INSERT INTO delegation_runs(id,host_id,host_incarnation,task_message_id,router_agent_id,router_session_id,router_turn_id,tool_call_id,target_agent_id,target_session_id,kind,assignment_id,task_id,source_user_message_id,task_revision,execution_status,delivery_status,updated_at)
          VALUES('X1','H','old','D1','RA','RS','RT1','C1','A','S1','worker','A1','T1','U1',1,'completed','accepted',7),('X2','H','old','D2','RA','RS','RT2','C2','A','S2','worker','A2','T2','U2',2,'running','pending',9);
        INSERT INTO reports(id,run_id,assignment_id,task_id,session_id,turn_id,call_id,kind,summary,evidence,task_revision,source_user_message_id,created_at)
          VALUES('R1','X1','A1','T1','S1','TR1','CR1','ready','Actual result','[]',1,'U1',7);
        INSERT INTO chat_messages(seq,id,direction,text,kind,created_at,state,thread_id)
          VALUES(1,'U1','user','Check CI','message',1,'handled','project:work'),(2,'U2','user','Research this','message',2,'claimed','project:personal');
        INSERT INTO chat_messages(seq,id,direction,text,kind,created_at,state,reply_to,task_id,report_id,run_id)
          VALUES(3,'O1','reply','Result ready','answer',8,'handled','U1','T1','R1','X1'),(4,'Q1','reply','Which date?','question',9,'handled','U2','T2',NULL,'X2');
        INSERT INTO task_chat_sources VALUES('T1','U1'),('T2','U2');
        INSERT INTO memory VALUES('global','preference','English','{"category":"preference","source_message_id":"U1"}',1,1,8),('global','old_topic','Unclassified',NULL,1,1,8),('personal','forgotten','',NULL,3,0,8),('work','lessons','Verify first','{"category":"lesson","source_message_id":"U1"}',1,1,8);
        INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,created_at,updated_at,reply_text) VALUES('DM1','worker','A2','S2','Check this','answered',8,9,'Observed');
        INSERT INTO triggers(id,kind,label,created_at,updated_at) VALUES('SCHED','interval','Legacy lookout',1,1);
        ''')
        db.commit()
        assert old.with_suffix('.db-wal').stat().st_size > 0
        args = [str(binary), 'migrate', '--from', str(old), '--to', str(new)]
        result = subprocess.run(args, capture_output=True, text=True, check=False)
        assert result.returncode == 0, (result.stderr, new.with_name(new.name+'.migration.json').read_text() if new.with_name(new.name+'.migration.json').exists() else None)
        report = json.loads(new.with_name(new.name+'.migration.json').read_text())
        assert report['before']['messages']==4 and report['unknown_executions']==1
        assert report['memory']['structured']==1 and report['memory']['historical_unclassified']==1
        assert report['memory']['forgotten_tombstones']==1 and report['memory']['markdown_sections']==1
        with sqlite3.connect(new) as migrated:
            assert migrated.execute('PRAGMA user_version').fetchone()[0]==7
            assert migrated.execute('SELECT count(*) FROM task_tags').fetchone()[0]==0
            assert migrated.execute('PRAGMA foreign_key_check').fetchall()==[]
            assert migrated.execute("SELECT id,seq FROM events WHERE id IN('U1','U2','O1','Q1') ORDER BY seq").fetchall()==[('U1',1),('U2',2),('O1',3),('Q1',4)]
            assert migrated.execute("SELECT status,accepted_report_id FROM tasks WHERE id='T1'").fetchone()==('done','R1')
            assert migrated.execute("SELECT dispatch_status,execution_status FROM executions WHERE id='X2'").fetchone()==('unknown','unknown')
            assert migrated.execute("SELECT state FROM questions WHERE id='Q1'").fetchone()==('open',)
            assert migrated.execute("SELECT count(*) FROM events WHERE state='pending'").fetchone()[0]==0
            assert migrated.execute("SELECT count(*) FROM schedules").fetchone()[0]==0
            assert migrated.execute("SELECT value,forgotten FROM k_memory WHERE key='forgotten'").fetchone()==('',1)
            doc = migrated.execute("SELECT source,body FROM k_sections WHERE doc LIKE '%/LESSONS.md'").fetchone()
            assert doc and doc[0]=='U1' and 'Verify first' in doc[1]
            assert migrated.execute("SELECT count(*) FROM k_fts WHERE kind='doc' AND k_fts MATCH ?", ('"Verify first"',)).fetchone()[0]==1
            assert migrated.execute("SELECT count(*) FROM k_fts WHERE kind='event' AND k_fts MATCH ?", ('"Unclassified"',)).fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM chat_messages').fetchone()[0]==4
        with sqlite3.connect(new.with_name(new.name+'.v2.backup.sqlite3')) as backup:
            assert backup.execute('SELECT count(*) FROM chat_messages').fetchone()[0]==4
        assert list(new.with_name(new.name+'.notes').glob('projects/*/LESSONS.md'))
        import os
        if os.name=='posix':assert new.with_name(new.name+'.notes').stat().st_mode & 0o077 == 0
        again = subprocess.run(args, capture_output=True, text=True, check=False)
        assert again.returncode != 0
        db.close()
        print(json.dumps({'case':'legacy-v2-wal-to-v7','status':'pass','counts':report['after'],'unknown_executions':report['unknown_executions'],'source_untouched':True,'existing_destination_rejected':True},ensure_ascii=False))

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--binary',type=Path,required=True);run(parser.parse_args().binary.resolve())
