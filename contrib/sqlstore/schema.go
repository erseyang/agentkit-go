package sqlstore

import (
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// Dialect 是数据库方言。
type Dialect string

const (
	Postgres Dialect = "postgres"
	SQLite   Dialect = "sqlite"
)

// DefaultTablePrefix 是默认表名前缀。
const DefaultTablePrefix = "agentkit_"

//go:embed schema/*.sql
var schemaFS embed.FS

// Migration 是一个版本的建表语句，已代入表名前缀。
type Migration struct {
	Version int // 从 1 开始递增；已发布的版本不会再修改
	Name    string
	// Statements 是按顺序执行的单条语句，不含结尾分号。
	Statements []string
}

// SQL 返回可直接写入迁移文件的完整脚本。
func (m Migration) SQL() string { return strings.Join(m.Statements, ";\n\n") + ";\n" }

// Migrations 返回某方言的全部建表语句，按版本升序。本包不会自动执行它们：
// 请纳入自己的迁移工具，升级本包后只需补上新增的版本。
//
// tablePrefix 为空时使用 DefaultTablePrefix，须与 Config.TablePrefix 一致。
// PostgreSQL 可带 schema，如 "agent.kit_"（schema 需已存在）。
func Migrations(d Dialect, tablePrefix string) ([]Migration, error) {
	prefix, err := checkPrefix(d, tablePrefix)
	if err != nil {
		return nil, err
	}
	files, err := fs.Glob(schemaFS, "schema/"+string(d)+"_*.sql") // 按文件名排序
	if err != nil {
		return nil, err
	}
	// 索引与表在同一 schema 下，索引名本身不能带 schema。
	index := prefix[strings.LastIndex(prefix, ".")+1:]
	var out []Migration
	for _, f := range files {
		b, err := schemaFS.ReadFile(f)
		if err != nil {
			return nil, err
		}
		_, rest, _ := strings.Cut(strings.TrimSuffix(path.Base(f), ".sql"), "_")
		num, name, _ := strings.Cut(rest, "_")
		version, err := strconv.Atoi(num)
		if err != nil {
			return nil, fmt.Errorf("sqlstore: schema file %s: %w", f, err)
		}
		sql := strings.NewReplacer("{{prefix}}", prefix, "{{index}}", index).Replace(string(b))
		m := Migration{Version: version, Name: name}
		for _, stmt := range strings.Split(sql, ";\n") {
			if stmt = strings.TrimSpace(stmt); stmt != "" {
				m.Statements = append(m.Statements, stmt)
			}
		}
		out = append(out, m)
	}
	return out, nil
}

var prefixRE = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*\.)?[A-Za-z_][A-Za-z0-9_]*$`)

func checkPrefix(d Dialect, prefix string) (string, error) {
	if d != Postgres && d != SQLite {
		return "", fmt.Errorf("sqlstore: unknown dialect %q", d)
	}
	if prefix == "" {
		return DefaultTablePrefix, nil
	}
	if !prefixRE.MatchString(prefix) {
		return "", fmt.Errorf("sqlstore: invalid table prefix %q", prefix)
	}
	if d == SQLite && strings.Contains(prefix, ".") {
		return "", errors.New("sqlstore: SQLite table prefix must not contain a schema")
	}
	if len(prefix)-strings.LastIndex(prefix, ".")-1 > 32 { // PostgreSQL 标识符最长 63 字节，超出会被截断
		return "", fmt.Errorf("sqlstore: table prefix %q is longer than 32 bytes", prefix)
	}
	return prefix, nil
}
