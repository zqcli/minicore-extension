-- Fixture extracted from e03fd774acf1ee5310c7f545d90a38d316a9fa80 src/store/mod.rs.

CREATE TABLE IF NOT EXISTS settings(
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    goal TEXT NOT NULL,
    acceptance TEXT NOT NULL,
    scope TEXT NOT NULL,
    source TEXT,
    status TEXT NOT NULL,
    blocked_reason TEXT,
    revision INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    accepted_assignment_id TEXT,
    accepted_report_id TEXT
);
CREATE INDEX IF NOT EXISTS tasks_created ON tasks(created_at);
CREATE INDEX IF NOT EXISTS tasks_scope_created ON tasks(scope, created_at);
CREATE INDEX IF NOT EXISTS tasks_status ON tasks(status, updated_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS tasks_scope ON tasks(scope, updated_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS tasks_lane ON tasks(scope, status, updated_at DESC, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS tasks_call
    ON tasks(json_extract(source,'$.session_id'), json_extract(source,'$.turn_id'), json_extract(source,'$.call_id'));

CREATE TABLE IF NOT EXISTS worker_sessions (
    id TEXT PRIMARY KEY,
    host_id TEXT NOT NULL,
    project_scope TEXT NOT NULL,
    worker_key TEXT NOT NULL,
    worker_profile TEXT NOT NULL,
    role TEXT,
    label TEXT,
    session_id TEXT UNIQUE,
    workspace TEXT,
    binding_revision INTEGER NOT NULL DEFAULT 0,
    create_operation_id TEXT UNIQUE,
    lifecycle TEXT NOT NULL CHECK(lifecycle IN ('creating','ready','unknown','retired')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS worker_sessions_active_key
    ON worker_sessions(host_id, project_scope, worker_key)
    WHERE lifecycle IN ('creating','ready','unknown');
CREATE INDEX IF NOT EXISTS worker_sessions_scope
    ON worker_sessions(project_scope, lifecycle, updated_at DESC);

CREATE TABLE IF NOT EXISTS assignments (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    worker_session_id TEXT NOT NULL REFERENCES worker_sessions(id),
    host_session_id TEXT NOT NULL,
    worker_profile TEXT NOT NULL,
    role TEXT,
    label TEXT,
    prompt TEXT NOT NULL DEFAULT '',
    source TEXT,
    source_user_message_id TEXT,
    status TEXT NOT NULL CHECK(status IN ('active','retiring','ended','cancelled')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    ended_at INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_assignment_per_worker
    ON assignments(worker_session_id)
    WHERE status IN ('active','retiring');
CREATE UNIQUE INDEX IF NOT EXISTS one_live_assignment_per_task
    ON assignments(task_id)
    WHERE status IN ('active','retiring');
CREATE INDEX IF NOT EXISTS assignments_task ON assignments(task_id, created_at);
CREATE INDEX IF NOT EXISTS assignments_host_session ON assignments(host_session_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS assignments_call
    ON assignments(json_extract(source,'$.session_id'), json_extract(source,'$.turn_id'), json_extract(source,'$.call_id'));

CREATE TABLE IF NOT EXISTS pending_agent_intents (
    id TEXT PRIMARY KEY,
    host_id TEXT NOT NULL,
    host_incarnation TEXT NOT NULL,
    router_agent_id TEXT NOT NULL,
    router_session_id TEXT NOT NULL,
    router_turn_id TEXT NOT NULL,
    tool_call_id TEXT,
    kind TEXT NOT NULL CHECK(kind IN ('helper_create','worker_delegate','clarify','helper_delegate')),
    source_user_message_id TEXT NOT NULL,
    assignment_id TEXT REFERENCES assignments(id),
    task_revision INTEGER,
    expected_agent_id TEXT NOT NULL,
    expected_session_id TEXT,
    helper_alias TEXT,
    clarified_report_id TEXT,
    state TEXT NOT NULL CHECK(state IN ('prepared','gate_bound','accepted','rejected','unknown','expired')),
    error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS pending_intents_origin
    ON pending_agent_intents(host_id, host_incarnation, router_session_id, router_turn_id, tool_call_id)
    WHERE tool_call_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS pending_intents_prepared_worker
    ON pending_agent_intents(router_session_id, router_turn_id, expected_session_id)
    WHERE state = 'prepared' AND expected_session_id IS NOT NULL AND kind IN ('worker_delegate','clarify');
CREATE UNIQUE INDEX IF NOT EXISTS pending_intents_helper_alias
    ON pending_agent_intents(router_session_id, router_turn_id, helper_alias)
    WHERE helper_alias IS NOT NULL AND state IN ('prepared','gate_bound');
CREATE INDEX IF NOT EXISTS pending_intents_turn
    ON pending_agent_intents(router_session_id, router_turn_id, state);

CREATE TABLE IF NOT EXISTS delegation_runs (
    id TEXT PRIMARY KEY,
    host_id TEXT NOT NULL,
    host_incarnation TEXT NOT NULL,
    task_message_id TEXT NOT NULL,
    parent_task_message_id TEXT,
    router_agent_id TEXT NOT NULL,
    router_session_id TEXT NOT NULL,
    router_turn_id TEXT NOT NULL,
    tool_call_id TEXT NOT NULL,
    target_agent_id TEXT NOT NULL,
    target_session_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('worker','helper')),
    assignment_id TEXT REFERENCES assignments(id),
    task_id TEXT REFERENCES tasks(id),
    source_user_message_id TEXT NOT NULL,
    task_revision INTEGER,
    dispatch_seq INTEGER NOT NULL DEFAULT 0,
    clarified_report_id TEXT,
    label TEXT,
    execution_status TEXT NOT NULL CHECK(execution_status IN ('queued','running','completed','failed','cancelled','not_executed','unknown')),
    execution_turn_id TEXT,
    delivery_status TEXT NOT NULL CHECK(delivery_status IN ('not_applicable','pending','accepted','failed','unknown')),
    result_message_id TEXT,
    host_revision INTEGER,
    recovery_source TEXT,
    accepted_at INTEGER,
    started_at INTEGER,
    settled_at INTEGER,
    fault_json TEXT,
    result_preview TEXT,
    dismissed INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    UNIQUE(host_id, host_incarnation, task_message_id),
    UNIQUE(host_id, host_incarnation, router_session_id, router_turn_id, tool_call_id)
);
CREATE INDEX IF NOT EXISTS runs_assignment ON delegation_runs(assignment_id, dispatch_seq DESC);
CREATE INDEX IF NOT EXISTS runs_target_session ON delegation_runs(target_session_id, accepted_at DESC);
CREATE INDEX IF NOT EXISTS runs_source ON delegation_runs(source_user_message_id, accepted_at);
CREATE INDEX IF NOT EXISTS runs_active ON delegation_runs(execution_status, delivery_status, updated_at);

CREATE TABLE IF NOT EXISTS reports (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL REFERENCES delegation_runs(id),
    assignment_id TEXT NOT NULL REFERENCES assignments(id),
    task_id TEXT NOT NULL REFERENCES tasks(id),
    session_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    summary TEXT NOT NULL,
    evidence TEXT,
    next_step TEXT,
    waiting_for TEXT,
    task_revision INTEGER NOT NULL,
    source_user_message_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE(run_id, turn_id, call_id)
);
CREATE INDEX IF NOT EXISTS reports_assignment ON reports(assignment_id, seq);
CREATE INDEX IF NOT EXISTS reports_task ON reports(task_id, seq);
CREATE INDEX IF NOT EXISTS reports_run ON reports(run_id, seq);

CREATE TABLE IF NOT EXISTS review_coverage (
    reviewer_report_id TEXT NOT NULL REFERENCES reports(id),
    target_report_id TEXT NOT NULL REFERENCES reports(id),
    PRIMARY KEY(reviewer_report_id, target_report_id)
);
CREATE INDEX IF NOT EXISTS review_coverage_target ON review_coverage(target_report_id);

CREATE TABLE IF NOT EXISTS task_review_grants (
    task_id TEXT PRIMARY KEY REFERENCES tasks(id),
    scope TEXT NOT NULL,
    authorized_revision INTEGER NOT NULL,
    reviewer_assignment_id TEXT NOT NULL REFERENCES assignments(id),
    reviewer_worker_session_id TEXT NOT NULL REFERENCES worker_sessions(id),
    reviewer_task_id TEXT NOT NULL REFERENCES tasks(id),
    reviewer_revision INTEGER NOT NULL,
    source_message_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('active','consumed','revoked')),
    consumed_report_id TEXT,
    consumed_reviewer_report_id TEXT,
    authorized_after_report_seq INTEGER NOT NULL DEFAULT 0,
    authorized_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_review_grants_reviewer ON task_review_grants(reviewer_assignment_id, status);

CREATE TABLE IF NOT EXISTS memory (
    scope TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    source TEXT,
    revision INTEGER NOT NULL,
    active INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(scope, key)
);
CREATE INDEX IF NOT EXISTS memory_scope_updated ON memory(scope, updated_at) WHERE active=1;

CREATE TABLE IF NOT EXISTS chat_calls (
    session_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    phase TEXT NOT NULL,
    args TEXT NOT NULL,
    result TEXT NOT NULL,
    PRIMARY KEY(session_id, turn_id, call_id, phase)
);

CREATE TABLE IF NOT EXISTS task_chat_sources (
    task_id TEXT NOT NULL REFERENCES tasks(id),
    message_id TEXT NOT NULL,
    PRIMARY KEY(task_id, message_id)
);
CREATE INDEX IF NOT EXISTS task_sources_message ON task_chat_sources(message_id);

CREATE TABLE IF NOT EXISTS chat_messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    direction TEXT NOT NULL CHECK(direction IN ('user','reply','report')),
    text TEXT NOT NULL,
    reply_to TEXT REFERENCES chat_messages(id),
    task_id TEXT,
    report_id TEXT,
    run_id TEXT REFERENCES delegation_runs(id),
    event_kind TEXT,
    host_result_message_id TEXT,
    bound_turn_id TEXT,
    wake_needed INTEGER NOT NULL DEFAULT 0,
    kind TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','claimed','handled','unknown')),
    claim_session TEXT,
    claim_turn TEXT,
    call_id TEXT,
    user_seq INTEGER,
    thread_id TEXT
);
CREATE INDEX IF NOT EXISTS chat_pending ON chat_messages(state, seq) WHERE direction!='reply';
CREATE INDEX IF NOT EXISTS chat_claim ON chat_messages(claim_session, claim_turn, state, seq);
CREATE INDEX IF NOT EXISTS chat_reply_parent ON chat_messages(reply_to, claim_session, claim_turn) WHERE direction='reply';
CREATE INDEX IF NOT EXISTS chat_reply_report ON chat_messages(report_id) WHERE direction='reply' AND report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS chat_reply_call ON chat_messages(claim_session, claim_turn, call_id) WHERE direction='reply';
CREATE INDEX IF NOT EXISTS chat_input_parent ON chat_messages(reply_to, seq);
CREATE INDEX IF NOT EXISTS chat_report_lookup ON chat_messages(report_id) WHERE report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS chat_report_event_dedupe
    ON chat_messages(event_kind, report_id)
    WHERE direction='report' AND report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS chat_run_event_dedupe
    ON chat_messages(event_kind, run_id)
    WHERE direction='report' AND report_id IS NULL AND run_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS agent_direct_messages (
    id TEXT PRIMARY KEY,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    source_thread_id TEXT,
    source_request_id TEXT,
    assignment_id_at_send TEXT,
    mode TEXT NOT NULL DEFAULT 'follow_up',
    text TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('accepted','bound','answered','failed','unknown')),
    host_request_id TEXT,
    bound_turn_id TEXT,
    error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    reply_text TEXT,
    reply_turn_id TEXT,
    answered_at INTEGER
);
CREATE INDEX IF NOT EXISTS direct_target ON agent_direct_messages(target_kind, target_id, created_at DESC);
CREATE INDEX IF NOT EXISTS direct_session ON agent_direct_messages(session_id, created_at DESC);

CREATE TABLE IF NOT EXISTS peer_observations (
    id TEXT PRIMARY KEY,
    project_scope TEXT NOT NULL,
    run_request_id TEXT,
    to_request_id TEXT,
    from_run_id TEXT REFERENCES delegation_runs(id),
    from_assignment_id TEXT NOT NULL REFERENCES assignments(id),
    from_task_id TEXT NOT NULL REFERENCES tasks(id),
    from_session_id TEXT NOT NULL,
    to_assignment_id TEXT NOT NULL REFERENCES assignments(id),
    to_task_id TEXT NOT NULL REFERENCES tasks(id),
    to_session_id TEXT NOT NULL,
    call_session TEXT NOT NULL,
    call_turn TEXT NOT NULL,
    call_id TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'follow_up',
    in_reply_to TEXT,
    host_message_id TEXT,
    bound_turn_id TEXT,
    history_position INTEGER,
    state TEXT NOT NULL CHECK(state IN ('gated','accepted','bound','rejected','unknown')),
    text TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    accepted_at INTEGER,
    bound_at INTEGER,
    UNIQUE(call_session, call_turn, call_id)
);
CREATE INDEX IF NOT EXISTS peer_obs_scope ON peer_observations(project_scope, created_at);
CREATE INDEX IF NOT EXISTS peer_obs_from ON peer_observations(from_assignment_id, created_at);
CREATE INDEX IF NOT EXISTS peer_obs_to ON peer_observations(to_assignment_id, created_at DESC);
CREATE INDEX IF NOT EXISTS peer_obs_target_msg ON peer_observations(to_session_id, host_message_id) WHERE host_message_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS thread_meta (
    thread_id TEXT PRIMARY KEY,
    pinned INTEGER NOT NULL DEFAULT 0,
    promoted_scope TEXT,
    context_summary TEXT,
    archived_at INTEGER,
    expires_at INTEGER,
    updated_at INTEGER NOT NULL,
    custom_title TEXT
);

CREATE TABLE IF NOT EXISTS thread_bindings (
    request_id TEXT PRIMARY KEY,
    project_scope TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS pruned_requests (
    request_id TEXT PRIMARY KEY,
    pruned_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS triggers (
    id TEXT PRIMARY KEY,
    thread_id TEXT,
    kind TEXT NOT NULL,
    label TEXT NOT NULL,
    spec_json TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 1,
    next_run_at INTEGER,
    last_fired_at INTEGER,
    last_status TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS triggers_thread ON triggers(thread_id) WHERE thread_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS agent_profiles (
    agent_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
