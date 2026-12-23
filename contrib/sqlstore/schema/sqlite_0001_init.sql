-- 时间列均为 Unix 微秒；data 列为 JSON 文本。

CREATE TABLE {{prefix}}runs (
    id         text   PRIMARY KEY,
    parent_id  text   NOT NULL,
    root_id    text   NOT NULL,
    session_id text   NOT NULL,
    agent_name text   NOT NULL,
    status     text   NOT NULL,
    version    integer NOT NULL,
    data       text   NOT NULL,
    created_at integer NOT NULL,
    updated_at integer NOT NULL
);

CREATE INDEX {{index}}runs_root_idx ON {{prefix}}runs (root_id);

CREATE INDEX {{index}}runs_status_idx ON {{prefix}}runs (status, updated_at);

CREATE TABLE {{prefix}}approvals (
    id          text   PRIMARY KEY,
    run_id      text   NOT NULL,
    root_run_id text   NOT NULL,
    status      text   NOT NULL,
    version     integer NOT NULL,
    data        text   NOT NULL,
    created_at  integer NOT NULL,
    expires_at  integer NOT NULL
);

CREATE INDEX {{index}}approvals_run_idx ON {{prefix}}approvals (run_id);

CREATE INDEX {{index}}approvals_root_idx ON {{prefix}}approvals (root_run_id);

CREATE INDEX {{index}}approvals_status_idx ON {{prefix}}approvals (status, expires_at);

CREATE TABLE {{prefix}}sessions (
    id             text   PRIMARY KEY,
    version        integer NOT NULL,
    turn_count     integer NOT NULL,
    summary        text   NOT NULL,
    summary_cursor integer NOT NULL,
    waiting_run_id text   NOT NULL,
    created_at     integer NOT NULL,
    updated_at     integer NOT NULL
);

CREATE TABLE {{prefix}}session_turns (
    session_id text   NOT NULL,
    idx        integer NOT NULL,
    run_id     text   NOT NULL,
    data       text   NOT NULL,
    created_at integer NOT NULL,
    PRIMARY KEY (session_id, idx)
);

-- 每个运行一行，序号在写事务内递增。ended_at 为 0 表示运行未结束。
CREATE TABLE {{prefix}}event_streams (
    run_id        text   PRIMARY KEY,
    last_seq      integer NOT NULL,
    ended_at      integer NOT NULL,
    deltas_pruned integer NOT NULL
);

CREATE INDEX {{index}}event_streams_prune_idx ON {{prefix}}event_streams (ended_at) WHERE ended_at > 0 AND deltas_pruned = 0;

CREATE TABLE {{prefix}}events (
    run_id     text   NOT NULL,
    seq        integer NOT NULL,
    type       text   NOT NULL,
    data       text   NOT NULL,
    created_at integer NOT NULL,
    PRIMARY KEY (run_id, seq)
);
