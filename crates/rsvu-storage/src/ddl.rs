//! SQLite DDL statements and fresh metadata seeding for `rsvu` Stage 1.

pub(crate) const CORE_DDL: &str = "
CREATE TABLE IF NOT EXISTS global_meta (
    singleton_id            INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    schema_version          INTEGER NOT NULL,
    privacy_policy_version  INTEGER NOT NULL DEFAULT 1,
    extractor_rule_version  INTEGER NOT NULL DEFAULT 1,
    global_rule_version     INTEGER NOT NULL DEFAULT 1,
    fts_tokenizer_version   INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS source_progress (
    host            TEXT NOT NULL,
    source_id       TEXT NOT NULL,
    file_identity   TEXT NOT NULL,
    byte_offset     INTEGER NOT NULL DEFAULT 0 CHECK (byte_offset >= 0),
    db_cursor       TEXT,
    fingerprint     TEXT NOT NULL,
    parser_version  INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (host, source_id)
);

CREATE TABLE IF NOT EXISTS repo_versions (
    repo_id         TEXT PRIMARY KEY,
    shared_version  INTEGER NOT NULL DEFAULT 0 CHECK (shared_version >= 0)
);

CREATE TABLE IF NOT EXISTS worktree_versions (
    repo_id         TEXT NOT NULL,
    worktree_id     TEXT NOT NULL,
    local_version   INTEGER NOT NULL DEFAULT 0 CHECK (local_version >= 0),
    PRIMARY KEY (repo_id, worktree_id)
);

CREATE VIEW IF NOT EXISTS project_versions AS
SELECT
    w.repo_id AS repo_id,
    w.worktree_id AS worktree_id,
    COALESCE(r.shared_version, 0) AS shared_version,
    w.local_version AS local_version
FROM worktree_versions AS w
LEFT JOIN repo_versions AS r ON r.repo_id = w.repo_id;

CREATE TABLE IF NOT EXISTS sessions (
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    subpath             TEXT,
    started_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL,
    pending_recompute   INTEGER NOT NULL DEFAULT 0 CHECK (pending_recompute IN (0, 1)),
    PRIMARY KEY (host, source_id, session_id)
);
CREATE INDEX IF NOT EXISTS idx_sessions_scope ON sessions (repo_id, worktree_id);

CREATE TABLE IF NOT EXISTS messages (
    id                  INTEGER PRIMARY KEY,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    message_id          TEXT NOT NULL,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    turn_seq            INTEGER NOT NULL CHECK (turn_seq >= 0),
    role                TEXT NOT NULL,
    created_at          INTEGER NOT NULL,
    byte_offset         INTEGER NOT NULL CHECK (byte_offset >= 0),
    byte_len            INTEGER NOT NULL CHECK (byte_len >= 0),
    content_hash        TEXT NOT NULL,
    redacted_content    TEXT NOT NULL,
    summary             TEXT NOT NULL,
    UNIQUE (host, source_id, session_id, message_id)
);
CREATE INDEX IF NOT EXISTS idx_messages_session_turn
    ON messages (host, source_id, session_id, turn_seq);
CREATE INDEX IF NOT EXISTS idx_messages_scope
    ON messages (repo_id, worktree_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_messages_scope_id
    ON messages (repo_id, worktree_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_messages_evidence_offset
    ON messages (host, source_id, session_id, byte_offset);

CREATE VIRTUAL TABLE IF NOT EXISTS fts_messages USING fts5(
    redacted_content,
    content='messages',
    content_rowid='id',
    tokenize='unicode61'
);

CREATE TABLE IF NOT EXISTS actions (
    id                  INTEGER PRIMARY KEY,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    action_id           TEXT NOT NULL,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    turn_seq            INTEGER NOT NULL CHECK (turn_seq >= 0),
    action_kind         TEXT NOT NULL,
    rel_path            TEXT,
    command_name        TEXT,
    exit_code           INTEGER,
    reverted            INTEGER NOT NULL DEFAULT 0 CHECK (reverted IN (0, 1)),
    evidence_offset     INTEGER NOT NULL CHECK (evidence_offset >= 0),
    created_at          INTEGER NOT NULL,
    UNIQUE (host, source_id, session_id, action_id)
);
CREATE INDEX IF NOT EXISTS idx_actions_scope_file ON actions (repo_id, worktree_id, rel_path);
CREATE INDEX IF NOT EXISTS idx_actions_scope_created
    ON actions (repo_id, worktree_id, created_at DESC, command_name);
CREATE INDEX IF NOT EXISTS idx_actions_session_turn
    ON actions (host, source_id, session_id, turn_seq);
CREATE INDEX IF NOT EXISTS idx_actions_evidence_offset
    ON actions (host, source_id, session_id, evidence_offset);

CREATE TABLE IF NOT EXISTS experience_candidates (
    id                  INTEGER PRIMARY KEY,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    turn_seq            INTEGER NOT NULL CHECK (turn_seq >= 0),
    end_turn_seq        INTEGER NOT NULL CHECK (end_turn_seq >= turn_seq),
    evidence_offset     INTEGER NOT NULL CHECK (evidence_offset >= 0),
    rule_version        INTEGER NOT NULL CHECK (rule_version >= 1),
    candidate_kind      TEXT NOT NULL,
    status              TEXT NOT NULL,
    confidence          INTEGER NOT NULL CHECK (confidence BETWEEN 0 AND 100),
    topic_key           TEXT,
    claim_text          TEXT NOT NULL,
    created_at          INTEGER NOT NULL,
    UNIQUE (repo_id, worktree_id, host, source_id, session_id, evidence_offset, rule_version)
);
CREATE INDEX IF NOT EXISTS idx_candidates_scope_topic
    ON experience_candidates (repo_id, worktree_id, status, topic_key);
CREATE INDEX IF NOT EXISTS idx_candidates_session_turn
    ON experience_candidates (host, source_id, session_id, turn_seq);
CREATE INDEX IF NOT EXISTS idx_candidates_repo_status_topic
    ON experience_candidates (repo_id, status, topic_key);
CREATE INDEX IF NOT EXISTS idx_candidates_evidence_offset
    ON experience_candidates (host, source_id, session_id, evidence_offset);

CREATE TABLE IF NOT EXISTS decisions (
    decision_id         TEXT PRIMARY KEY,
    scope_kind          TEXT NOT NULL CHECK (scope_kind IN ('repo', 'worktree', 'global')),
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT,
    topic_key           TEXT,
    confirmation_state  TEXT NOT NULL CHECK (confirmation_state IN ('inferred', 'confirmed')),
    status              TEXT NOT NULL CHECK (status IN ('active', 'superseded', 'revoked')),
    superseded_by       TEXT,
    valid_from          INTEGER NOT NULL,
    valid_until         INTEGER,
    rule_version        INTEGER NOT NULL CHECK (rule_version >= 1),
    summary_text        TEXT NOT NULL
);
DROP INDEX IF EXISTS idx_decisions_global_active;
CREATE INDEX IF NOT EXISTS idx_decisions_repo_status
    ON decisions (repo_id, scope_kind, status, topic_key);
CREATE INDEX IF NOT EXISTS idx_decisions_repo_confirmed
    ON decisions (repo_id, scope_kind, status, confirmation_state, valid_from DESC);
CREATE INDEX IF NOT EXISTS idx_decisions_worktree_active
    ON decisions (repo_id, scope_kind, worktree_id, status, valid_from DESC);
CREATE INDEX IF NOT EXISTS idx_decisions_global_only_active
    ON decisions (scope_kind, status, confirmation_state, valid_from DESC)
    WHERE scope_kind = 'global';
CREATE INDEX IF NOT EXISTS idx_decisions_repo_scope_topic
    ON decisions (repo_id, scope_kind, topic_key, worktree_id);

CREATE TABLE IF NOT EXISTS decision_evidence (
    decision_id         TEXT NOT NULL,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    message_id          TEXT NOT NULL,
    evidence_offset     INTEGER NOT NULL CHECK (evidence_offset >= 0),
    created_at          INTEGER NOT NULL,
    PRIMARY KEY (decision_id, host, source_id, session_id, message_id, evidence_offset),
    FOREIGN KEY (decision_id) REFERENCES decisions(decision_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_decision_evidence_msg
    ON decision_evidence (host, source_id, session_id, message_id, decision_id);

CREATE TABLE IF NOT EXISTS external_pk_state (
    host            TEXT NOT NULL,
    source_id       TEXT NOT NULL,
    pk_kind         INTEGER NOT NULL CHECK (pk_kind IN (1, 2)),
    pk_int          INTEGER NOT NULL DEFAULT 0,
    pk_text         TEXT NOT NULL DEFAULT '',
    content_sha256  TEXT NOT NULL,
    sync_gen        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (host, source_id, pk_kind, pk_int, pk_text)
);

CREATE INDEX IF NOT EXISTS idx_external_pk_gen
    ON external_pk_state (host, source_id, sync_gen, pk_kind, pk_int, pk_text);

CREATE TABLE IF NOT EXISTS cursor_pending_composers (
    host        TEXT NOT NULL,
    source_id   TEXT NOT NULL,
    composer_id TEXT NOT NULL,
    PRIMARY KEY (host, source_id, composer_id)
);

CREATE TABLE IF NOT EXISTS opencode_session_scopes (
    host              TEXT NOT NULL,
    source_id         TEXT NOT NULL,
    session_id        TEXT NOT NULL,
    scope_fingerprint TEXT NOT NULL,
    PRIMARY KEY (host, source_id, session_id)
);

CREATE TABLE IF NOT EXISTS opencode_pending_sessions (
    host        TEXT NOT NULL,
    source_id   TEXT NOT NULL,
    session_id  TEXT NOT NULL,
    PRIMARY KEY (host, source_id, session_id)
);

CREATE TABLE IF NOT EXISTS opencode_stage_meta (
    host        TEXT NOT NULL,
    source_id   TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN (
                    'project', 'session', 'message',
                    'excluded_project', 'excluded_session', 'excluded_message'
                )),
    key_id      TEXT NOT NULL,
    parent_id   TEXT NOT NULL DEFAULT '',
    role        TEXT NOT NULL DEFAULT '',
    workdir     TEXT,
    created_at  INTEGER,
    sync_gen    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (host, source_id, kind, key_id)
);

CREATE INDEX IF NOT EXISTS idx_opencode_stage_parent
    ON opencode_stage_meta (host, source_id, kind, parent_id, key_id);

CREATE TABLE IF NOT EXISTS opencode_seen_parts (
    host        TEXT NOT NULL,
    source_id   TEXT NOT NULL,
    session_id  TEXT NOT NULL,
    part_id     TEXT NOT NULL,
    PRIMARY KEY (host, source_id, session_id, part_id)
);

CREATE TABLE IF NOT EXISTS privacy_exclusion_rules (
    rule_id     TEXT PRIMARY KEY,
    rule_kind   TEXT NOT NULL CHECK (rule_kind IN ('prefix', 'component', 'glob', 'harness', 'project')),
    pattern     TEXT NOT NULL,
    origin      TEXT NOT NULL DEFAULT 'legacy_migration',
    created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS forgotten_sessions (
    host         TEXT NOT NULL,
    session_id   TEXT NOT NULL,
    source_hint  TEXT NOT NULL DEFAULT '',
    origin       TEXT NOT NULL DEFAULT 'legacy_migration',
    forgotten_at INTEGER NOT NULL,
    PRIMARY KEY (host, session_id)
);

CREATE TABLE IF NOT EXISTS privacy_migration_state (
    singleton_id          INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    policy_migrated       INTEGER NOT NULL DEFAULT 0 CHECK (policy_migrated IN (0, 1)),
    locked_policy_version INTEGER NOT NULL DEFAULT 1 CHECK (locked_policy_version >= 1),
    legacy_config_sha256  TEXT NOT NULL DEFAULT '',
    tombstones_imported   INTEGER NOT NULL DEFAULT 0 CHECK (tombstones_imported >= 0),
    exclusions_imported   INTEGER NOT NULL DEFAULT 0 CHECK (exclusions_imported >= 0),
    migrated_at           INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS scope_path_registry (
    repo_id     TEXT NOT NULL,
    worktree_id TEXT NOT NULL,
    scope_path  TEXT NOT NULL,
    PRIMARY KEY (repo_id, worktree_id, scope_path)
);
";

pub(crate) const SEED_GLOBAL_META_SQL: &str = "
INSERT INTO global_meta (
    singleton_id, schema_version, privacy_policy_version,
    extractor_rule_version, global_rule_version, fts_tokenizer_version
) VALUES (1, 1, 1, 1, 1, 1);
";
