package sqltool

import (
	"errors"
	"testing"
)

func TestBasicGuard(t *testing.T) {
	allowed := []string{
		"SELECT 1",
		"select id, name from users where id = 1;",
		"WITH t AS (SELECT 1 AS x) SELECT x FROM t",
		"(SELECT 1) UNION ALL (SELECT 2)",
		"SELECT 'DELETE FROM t; DROP TABLE x' AS s",                // 字符串内容不参与判断
		"SELECT 1 -- DELETE FROM t\n",                              // 注释内容不参与判断
		"SELECT /* UPDATE */ 1",                                    // 块注释
		`SELECT "update" FROM t`,                                   // 带引号的标识符
		"SELECT replace(name, 'a', 'b'), insert('abc', 1, 1, 'x')", // 同名函数
		"SELECT updated_at, created_by, deleted FROM t",            // 关键字是子串
		"SELECT * FROM t WHERE note = 'it''s'",
		"SELECT 1 FROM t WHERE id = $1",
		"SELECT * FROM t FOR SYSTEM_TIME AS OF '2020-01-01'",
	}
	for _, q := range allowed {
		if err := (BasicGuard{}).Check(q); err != nil {
			t.Errorf("should allow %q: %v", q, err)
		}
	}

	rejected := []string{
		"DELETE FROM t",
		"UPDATE t SET a = 1",
		"INSERT INTO t VALUES (1)",
		"DROP TABLE t",
		"SELECT 1; DELETE FROM t",
		"SELECT 1; SELECT 2",
		"WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
		"WITH d AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM d",
		"SELECT * INTO new_t FROM t",
		"SELECT * FROM t INTO OUTFILE '/tmp/x'",
		"SELECT * FROM t FOR UPDATE",
		"SELECT * FROM t FOR SHARE",
		"SELECT * FROM t FOR NO KEY UPDATE",
		"SELECT pg_sleep(100)",
		"SELECT SLEEP(10)",
		"SELECT load_file('/etc/passwd')",
		"SELECT pg_read_file('/etc/passwd')",
		"SELECT * FROM dblink('host=evil', 'select 1') AS t(x int)",
		"SELECT set_config('role', 'admin', false)",
		"SELECT nextval('seq')",
		"SELECT /*! DELETE FROM t */ 1",
		"EXPLAIN ANALYZE DELETE FROM t",
		"SHOW TABLES",
		"PRAGMA table_info(t)",
		"ATTACH DATABASE 'x' AS y",
		"SET ROLE admin",
		"COPY t TO PROGRAM 'rm -rf /'",
		"CALL proc()",
		"SELECT 'unterminated",
		"SELECT /* unterminated",
		// MySQL：反斜杠转义让字符串在数据库眼中延续到后面，守卫必须按该解释也检查一遍。
		`SELECT 'a\' ; DELETE FROM t; -- '`,
		// PostgreSQL：标准字符串中反斜杠是普通字符，引号在此结束，后面是代码。
		`SELECT 'C:\' ; DELETE FROM t; SELECT ' x'`,
		// PostgreSQL dollar quote 外的代码同样要检查。
		"SELECT $$ x $$; DROP TABLE t",
		"SELECT $tag$ $$ $tag$, 1; DELETE FROM t",
		// MySQL 中 $$ 不是字符串：按“非 dollar quote”解释时 DELETE 可见。
		"SELECT $$, 1 FROM t WHERE 1 = 1 UNION SELECT 1 FROM t; DELETE FROM t $$",
	}
	for _, q := range rejected {
		if err := (BasicGuard{}).Check(q); !errors.Is(err, ErrRejected) {
			t.Errorf("should reject %q, got %v", q, err)
		}
	}
}
