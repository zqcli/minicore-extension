use super::*;

fn create(db: &mut Store, router: &CallContext, event: &str, title: &str, tags: Value) -> Value {
    send(db, event, title);
    assert_eq!(claim(db, router), event);
    let id = db
        .tool(
            router,
            "task",
            json!({"action":"create","event_id":event,"title":title,"goal":"verify output","tags":tags}),
        )
        .unwrap()["task_id"]
        .clone();
    db.tool(router, "inbox", json!({"action":"finish","event_id":event}))
        .unwrap();
    id
}

#[test]
fn task_tags_round_trip_filters_and_preserve_business_record() {
    let mut db = store();
    let r = who(Role::Router, "tags");
    let first = create(
        &mut db,
        &r,
        "first",
        "Compile Windows",
        json!(["Windows", "windows", "ＣＩ", "ci"]),
    );
    let second = create(&mut db, &r, "second", "Compile Linux", json!(["CI"]));
    let plain = create(&mut db, &r, "plain", "Unclassified", json!([]));
    let original = one(
        &db.conn,
        "SELECT * FROM tasks WHERE id=?",
        [first.as_str().unwrap()],
    )
    .unwrap();
    let get = |db: &mut Store, id: &Value| db.ipc("task_detail", json!({"task_id":id})).unwrap();
    assert_eq!(get(&mut db, &first)["tags"], json!(["ci", "windows"]));
    assert_eq!(get(&mut db, &plain)["tags"], json!([]));
    let listed = db
        .tool(&r, "task", json!({"action":"list_tags","query":"ＣＩ"}))
        .unwrap();
    assert_eq!(listed["total"], 1);
    assert_eq!(listed["rows"][0]["tag"], "ci");
    assert_eq!(listed["rows"][0]["task_count"], 2);
    let page = db
        .ipc(
            "work_page",
            json!({"mode":"tasks","tags":["CI","WINDOWS"],"status":"todo","search":"Compile"}),
        )
        .unwrap();
    assert_eq!(page["total"], 1);
    assert_eq!(page["rows"][0]["id"], first);
    assert_eq!(page["rows"][0]["tags"], json!(["ci", "windows"]));
    let p = db
        .ipc("work_page", json!({"mode":"tasks","tags":["ci"],"limit":1}))
        .unwrap();
    assert_eq!(p["total"], 2);
    let next = db
        .ipc(
            "work_page",
            json!({"mode":"tasks","tags":["ci"],"limit":1,"cursor":p["next_cursor"]}),
        )
        .unwrap();
    assert_ne!(p["rows"][0]["id"], next["rows"][0]["id"]);
    assert!(next["next_cursor"].is_null());

    send(
        &mut db,
        "relabel",
        "Label both compilation tasks as builds.",
    );
    claim(&mut db, &r);
    db.tool(&r, "task", json!({"action":"tags","event_id":"relabel","task_ids":[first, second],"add":["Build","build"],"remove":["CI"]})).unwrap();
    assert_eq!(get(&mut db, &first)["tags"], json!(["build", "windows"]));
    assert_eq!(get(&mut db, &second)["tags"], json!(["build"]));
    assert_eq!(
        one(
            &db.conn,
            "SELECT * FROM tasks WHERE id=?",
            [first.as_str().unwrap()]
        )
        .unwrap(),
        original
    );
    assert_eq!(
        db.ipc("work_page", json!({"mode":"tasks","tags":["ci"]}))
            .unwrap()["total"],
        0
    );
}

#[test]
fn task_tags_reject_non_router_bad_input_and_rollback_bulk_failure() {
    let mut db = store();
    let r = who(Role::Router, "tags");
    let first = create(&mut db, &r, "a", "First", json!(["initial"]));
    let second = create(&mut db, &r, "b", "Second", json!([]));
    db.conn
        .execute(
            "UPDATE tasks SET scope='private' WHERE id=?",
            [second.as_str().unwrap()],
        )
        .unwrap();
    send(&mut db, "bulk", "Label selected tasks.");
    claim(&mut db, &r);
    let invalid =
        json!({"action":"tags","event_id":"bulk","task_ids":[first,second],"add":["new"]});
    assert!(db.tool(&r, "task", invalid).is_err());
    assert_eq!(
        db.ipc("task_detail", json!({"task_id":first})).unwrap()["tags"],
        json!(["initial"])
    );
    assert!(
        db.tool(
            &who(Role::Worker, "worker"),
            "task",
            json!({"action":"tags","event_id":"bulk","task_ids":[first],"add":["new"]})
        )
        .is_err()
    );
    assert!(
        db.tool(
            &r,
            "task",
            json!({"action":"tags","event_id":"bulk","task_ids":[first],"add":[""]})
        )
        .is_err()
    );
    assert!(
        db.tool(
            &r,
            "task",
            json!({"action":"tags","event_id":"does-not-exist","task_ids":[first],"add":["new"]})
        )
        .is_err()
    );
    assert!(db.tool(&r,"task",json!({"action":"tags","event_id":"bulk","task_ids":[first,"does-not-exist"],"add":["new"]})).is_err());
    assert_eq!(
        db.ipc("task_detail", json!({"task_id":first})).unwrap()["tags"],
        json!(["initial"])
    );
}

#[test]
fn v5_tasks_upgrade_with_empty_tags_and_identical_business_data() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("ledger");
    let mut db = Store::open(&path).unwrap();
    let r = who(Role::Router, "create");
    let tid = create(&mut db, &r, "legacy", "A pre-existing task", json!([]));
    let before = one(
        &db.conn,
        "SELECT * FROM tasks WHERE id=?",
        [tid.as_str().unwrap()],
    )
    .unwrap();
    db.conn
        .execute_batch("DROP TABLE task_tags; PRAGMA user_version=5;")
        .unwrap();
    drop(db);
    for _ in 0..2 {
        let mut reopened = Store::open(&path).unwrap();
        assert_eq!(
            reopened
                .conn
                .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            6
        );
        assert_eq!(
            one(
                &reopened.conn,
                "SELECT * FROM tasks WHERE id=?",
                [tid.as_str().unwrap()]
            )
            .unwrap(),
            before
        );
        assert_eq!(
            reopened.ipc("task_detail", json!({"task_id":tid})).unwrap()["tags"],
            json!([])
        );
        assert_eq!(
            reopened
                .conn
                .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                    .get::<_, i64>(
                    0
                ))
                .unwrap(),
            0
        );
    }
}

#[test]
fn tags_pages_across_thirty_thousand_tasks() {
    let mut db = store();
    send(
        &mut db,
        "fixture",
        "Synthetic cross-project tagging workload",
    );
    let tx = db.conn.transaction().unwrap();
    tx.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<199)
         INSERT INTO projects SELECT printf('p-%03d',i),printf('Project %03d',i),'owner',i FROM n;
         WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<29999)
         INSERT INTO tasks(id,project_id,scope,title,goal,acceptance,constraints,kind,status,revision,origin_event_id,created_at,updated_at)
         SELECT printf('t-%05d',i),printf('p-%03d',i%200),'owner',printf('Build %05d',i),'verify output','[]','[]','deliverable',CASE WHEN i%3=0 THEN 'done' ELSE 'todo' END,1,'fixture',i,i FROM n;
         INSERT INTO task_tags(task_id,tag) SELECT id,'platform' FROM tasks WHERE updated_at%2=0;
         INSERT INTO task_tags(task_id,tag) SELECT id,'ci' FROM tasks WHERE updated_at%5=0;",
    ).unwrap();
    tx.commit().unwrap();
    let start = std::time::Instant::now();
    let mut seen = std::collections::HashSet::new();
    let mut query = json!({"mode":"tasks","tags":["platform","ci"],"view":"open","limit":100});
    loop {
        let page = db.ipc("work_page", query.clone()).unwrap();
        assert_eq!(page["total"], 2000);
        for row in page["rows"].as_array().unwrap() {
            assert_eq!(row["status"], "todo");
            assert_eq!(row["tags"], json!(["ci", "platform"]));
            assert!(seen.insert(row["id"].as_str().unwrap().to_owned()));
        }
        if page["next_cursor"].is_null() {
            break;
        }
        query["cursor"] = page["next_cursor"].clone();
    }
    assert_eq!(seen.len(), 2000);
    let project = db
        .ipc(
            "work_page",
            json!({"mode":"tasks","tags":["ci","platform"],"project_id":"p-000","view":"open"}),
        )
        .unwrap();
    assert_eq!(project["total"], 100);
    eprintln!(
        "30k task cross-project multi-tag pagination: 2,000 unique matches in {:?}",
        start.elapsed()
    );
}
