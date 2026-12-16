package exampleutil

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// 导入本包时自动加载仓库根目录的 .env，示例可在任意目录下 go run。
// 已存在的环境变量优先，不会被 .env 覆盖（与 shell 中 export 的值保持一致）。
func init() {
	path := findDotEnv()
	if path == "" {
		return
	}
	if err := loadDotEnv(path); err != nil {
		fmt.Fprintf(os.Stderr, "[exampleutil] 读取 %s 失败：%v\n", path, err)
	}
}

// findDotEnv 返回仓库根目录下的 .env 路径，不存在时返回空串。
// 先从当前目录向上查找 go.mod 所在目录；找不到时退回到本源文件所在的仓库（go run 时可用）。
func findDotEnv() string {
	var roots []string
	if wd, err := os.Getwd(); err == nil {
		if root := findModuleRoot(wd); root != "" {
			roots = append(roots, root)
		}
	}
	if _, file, _, ok := runtime.Caller(0); ok {
		// file = <root>/examples/internal/exampleutil/dotenv.go
		roots = append(roots, filepath.Join(filepath.Dir(file), "..", "..", ".."))
	}
	for _, root := range roots {
		p := filepath.Join(root, ".env")
		if fi, err := os.Stat(p); err == nil && fi.Mode().IsRegular() {
			return p
		}
	}
	return ""
}

func findModuleRoot(dir string) string {
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return ""
		}
		dir = parent
	}
}

// loadDotEnv 把 .env 中尚未设置的变量写入进程环境。
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, val, ok := parseDotEnvLine(sc.Text())
		if !ok {
			continue
		}
		if _, exists := os.LookupEnv(key); exists {
			continue
		}
		if err := os.Setenv(key, val); err != nil {
			return err
		}
	}
	return sc.Err()
}

// parseDotEnvLine 解析一行 shell 风格的 KEY=value：
// 支持 export 前缀、单/双引号包裹的值，以及未加引号值后的 " # 注释"。
func parseDotEnvLine(line string) (key, val string, ok bool) {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, "#") {
		return "", "", false
	}
	line = strings.TrimPrefix(line, "export ")
	key, val, found := strings.Cut(line, "=")
	if !found {
		return "", "", false
	}
	key = strings.TrimSpace(key)
	if key == "" || strings.ContainsAny(key, " \t") {
		return "", "", false
	}
	val = strings.TrimSpace(val)
	if n := len(val); n >= 2 && (val[0] == '"' || val[0] == '\'') {
		if end := strings.IndexByte(val[1:], val[0]); end >= 0 {
			return key, val[1 : 1+end], true
		}
	}
	if i := strings.Index(val, " #"); i >= 0 {
		val = strings.TrimSpace(val[:i])
	}
	return key, val, true
}
