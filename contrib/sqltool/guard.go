package sqltool

import (
	"errors"
	"fmt"
	"strings"
)

// Guard 在执行前检查 SQL。它是只读账号与只读事务之外的第二道防线。
type Guard interface {
	Check(query string) error
}

// ErrRejected 表示 SQL 被守卫拒绝。
var ErrRejected = errors.New("sqltool: query rejected")

// BasicGuard 是零依赖的词法守卫：
//   - 只允许单条以 SELECT / WITH 开头的语句；
//   - 拒绝写入、DDL、权限、锁、导出与会话修改关键字（含 CTE 中的数据修改语句）；
//   - 拒绝具有副作用或可读写服务器文件的函数（pg_sleep、load_file、dblink 等）；
//   - 拒绝 MySQL 可执行注释 /*! ... */。
//
// 各方言对字符串的理解不同（MySQL 的反斜杠转义、PostgreSQL 的 $tag$ 字符串）。
// 若守卫把数据库眼中的代码误当成字符串，攻击者就能藏进语句，所以守卫按所有
// 词法解释分别检查，任一解释下出现违规即拒绝。它是“宁可误拒”的保守实现。
type BasicGuard struct{}

type lexMode struct{ backslash, dollar bool }

var lexModes = []lexMode{{false, false}, {true, false}, {false, true}, {true, true}}

var deniedWords = map[string]bool{
	"INSERT": true, "UPDATE": true, "DELETE": true, "MERGE": true, "UPSERT": true,
	"CREATE": true, "ALTER": true, "DROP": true, "TRUNCATE": true, "RENAME": true, "COMMENT": true,
	"GRANT": true, "REVOKE": true, "CALL": true, "EXEC": true, "EXECUTE": true, "DO": true,
	"COPY": true, "ATTACH": true, "DETACH": true, "PRAGMA": true, "VACUUM": true, "ANALYZE": true,
	"REINDEX": true, "CLUSTER": true, "LOCK": true, "UNLOCK": true, "SET": true, "RESET": true,
	"LOAD": true, "HANDLER": true, "INTO": true, "OUTFILE": true, "DUMPFILE": true,
	"PREPARE": true, "DEALLOCATE": true, "LISTEN": true, "NOTIFY": true, "SAVEPOINT": true,
	"COMMIT": true, "ROLLBACK": true, "BEGIN": true, "START": true, "SHUTDOWN": true, "KILL": true,
}

// 以函数形式出现时允许的词（与同名语句区分）。
var functionWords = map[string]bool{"INSERT": true, "REPLACE": true}

var deniedFuncs = map[string]bool{
	"PG_SLEEP": true, "PG_SLEEP_FOR": true, "PG_SLEEP_UNTIL": true, "SLEEP": true, "BENCHMARK": true,
	"PG_READ_FILE": true, "PG_READ_BINARY_FILE": true, "PG_LS_DIR": true, "PG_STAT_FILE": true,
	"LO_IMPORT": true, "LO_EXPORT": true, "LO_UNLINK": true, "DBLINK": true, "DBLINK_EXEC": true,
	"PG_TERMINATE_BACKEND": true, "PG_CANCEL_BACKEND": true, "PG_RELOAD_CONF": true,
	"SET_CONFIG": true, "NEXTVAL": true, "SETVAL": true, "TXID_CURRENT": true,
	"PG_ADVISORY_LOCK": true, "PG_ADVISORY_XACT_LOCK": true, "GET_LOCK": true,
	"LOAD_FILE": true, "LOAD_EXTENSION": true, "SYS_EXEC": true, "SYS_EVAL": true,
	"WRITEFILE": true, "READFILE": true, "EDIT": true, "FTS3_TOKENIZER": true,
}

type token struct {
	word  string // 大写关键字 / 标识符；标点时为空
	punct byte
}

// Check 实现 Guard。
func (BasicGuard) Check(query string) error {
	if strings.Contains(query, "/*!") {
		return fmt.Errorf("%w: executable comments are not allowed", ErrRejected)
	}
	for _, m := range lexModes {
		toks, err := lex(query, m)
		if err != nil {
			return err
		}
		if err := checkTokens(toks); err != nil {
			return err
		}
	}
	return nil
}

func checkTokens(toks []token) error {
	// 去掉结尾分号；中间出现分号即多语句。
	for len(toks) > 0 && toks[len(toks)-1].punct == ';' {
		toks = toks[:len(toks)-1]
	}
	first := ""
	for i, t := range toks {
		if t.punct == ';' {
			return fmt.Errorf("%w: only a single statement is allowed", ErrRejected)
		}
		if t.word == "" {
			continue
		}
		if first == "" {
			first = t.word
		}
		next := byte(0)
		if i+1 < len(toks) {
			next = toks[i+1].punct
		}
		if next == '(' {
			if deniedFuncs[t.word] {
				return fmt.Errorf("%w: function %s is not allowed", ErrRejected, strings.ToLower(t.word))
			}
			if functionWords[t.word] {
				continue
			}
		}
		if deniedWords[t.word] {
			return fmt.Errorf("%w: %s is not allowed in a read-only query", ErrRejected, t.word)
		}
		if t.word == "FOR" && i+1 < len(toks) && (toks[i+1].word == "SHARE" || toks[i+1].word == "NO" || toks[i+1].word == "KEY") {
			return fmt.Errorf("%w: locking clauses are not allowed", ErrRejected)
		}
	}
	if first != "SELECT" && first != "WITH" {
		return fmt.Errorf("%w: only SELECT / WITH queries are allowed", ErrRejected)
	}
	return nil
}

// lex 把 SQL 切成关键字 / 标识符与标点，跳过注释、字符串与带引号标识符。
func lex(q string, m lexMode) ([]token, error) {
	var toks []token
	n := len(q)
	for i := 0; i < n; {
		c := q[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f':
			i++
		case c == '-' && i+1 < n && q[i+1] == '-' && (i+2 >= n || isSpace(q[i+2])):
			// MySQL 只把“-- ”后跟空白视为注释；按最严格的规则处理，避免把代码当注释。
			for i < n && q[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && q[i+1] == '*':
			end := strings.Index(q[i+2:], "*/")
			if end < 0 {
				return nil, fmt.Errorf("%w: unterminated comment", ErrRejected)
			}
			i += end + 4
		case c == '\'':
			j, err := skipQuoted(q, i, '\'', m.backslash)
			if err != nil {
				return nil, err
			}
			i = j
		case c == '"' || c == '`':
			j, err := skipQuoted(q, i, c, c == '"' && m.backslash)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{word: "\x00ident"})
			i = j
		case c == '$' && m.dollar:
			j, ok, err := skipDollar(q, i)
			if err != nil {
				return nil, err
			}
			if ok {
				i = j
				continue
			}
			i++ // $1 之类的参数占位
		case isWord(c):
			j := i
			for j < n && isWord(q[j]) {
				j++
			}
			toks = append(toks, token{word: strings.ToUpper(q[i:j])})
			i = j
		default:
			toks = append(toks, token{punct: c})
			i++
		}
	}
	return toks, nil
}

func skipQuoted(q string, i int, quote byte, backslash bool) (int, error) {
	for j := i + 1; j < len(q); j++ {
		switch {
		case backslash && q[j] == '\\':
			j++
		case q[j] == quote:
			if j+1 < len(q) && q[j+1] == quote { // 两个引号表示转义
				j++
				continue
			}
			return j + 1, nil
		}
	}
	return 0, fmt.Errorf("%w: unterminated quoted text", ErrRejected)
}

// skipDollar 跳过 $tag$...$tag$；不是 dollar quote 时 ok 为 false。
func skipDollar(q string, i int) (int, bool, error) {
	j := i + 1
	for j < len(q) && (isWord(q[j]) && !(q[j] >= '0' && q[j] <= '9' && j == i+1)) {
		j++
	}
	if j >= len(q) || q[j] != '$' {
		return 0, false, nil
	}
	tag := q[i : j+1]
	end := strings.Index(q[j+1:], tag)
	if end < 0 {
		return 0, false, fmt.Errorf("%w: unterminated dollar-quoted text", ErrRejected)
	}
	return j + 1 + end + len(tag), true, nil
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' }

func isWord(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c >= 0x80
}
