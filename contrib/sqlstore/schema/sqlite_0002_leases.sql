-- 执行租约：lease_token 为 0 表示没有租约，lease_until 为 Unix 微秒。
-- cancel_requested 为 1 表示有人请求取消。续租与取消请求不改变 version。

ALTER TABLE {{prefix}}runs ADD COLUMN lease_token integer NOT NULL DEFAULT 0;

ALTER TABLE {{prefix}}runs ADD COLUMN lease_until integer NOT NULL DEFAULT 0;

ALTER TABLE {{prefix}}runs ADD COLUMN cancel_requested integer NOT NULL DEFAULT 0;

CREATE INDEX {{index}}runs_lease_idx ON {{prefix}}runs (lease_until) WHERE status IN ('running', 'partially_waiting') AND lease_token > 0;

-- 见过的最大租约令牌，用于拒绝已失去租约的执行方写入。
ALTER TABLE {{prefix}}event_streams ADD COLUMN fence integer NOT NULL DEFAULT 0;
