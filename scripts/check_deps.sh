#!/usr/bin/env bash
# CI 门禁：根模块零第三方依赖 + DDD 单向依赖。
set -euo pipefail
cd "$(dirname "$0")/.."

MOD=$(go list -m)
fail=0

# 1. 根 go.mod 不允许任何 require。
if grep -Eq '^[[:space:]]*require([[:space:]]|\()' go.mod; then
  echo "FAIL: root go.mod must not require third-party modules"
  fail=1
fi

# 2. 根模块所有包（含测试）只能依赖标准库与本模块。
ext=$(go list -deps -test -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./... | grep -v "^${MOD}" || true)
if [ -n "$ext" ]; then
  echo "FAIL: third-party imports in root module:"; echo "$ext"
  fail=1
fi

# 3. 分层规则：core ← port ← app ← adapter / contrib（只检查非测试导入）。
#    core/* 下每个业务包内聚领域对象、仓储接口与内存实现，只能依赖 core 与 internal。
#    pkgprefix | 允许依赖的本模块前缀（空格分隔）
rules=(
  "${MOD}/core/|${MOD}/core/ ${MOD}/internal/"
  "${MOD}/port/|${MOD}/core/"
  "${MOD}/internal/|${MOD}/internal/"
  "${MOD}/app/|${MOD}/app/ ${MOD}/port/ ${MOD}/core/ ${MOD}/internal/"
)
while read -r pkg imports; do
  for rule in "${rules[@]}"; do
    prefix=${rule%%|*}; allowed=${rule#*|}
    [[ "$pkg/" == "$prefix"* ]] || continue
    for imp in $imports; do
      [[ "$imp" == "$MOD"* ]] || continue
      ok=0
      for a in $allowed; do
        [[ "$imp/" == "${a%/}/"* ]] && ok=1
      done
      if [ $ok -eq 0 ]; then
        echo "FAIL: $pkg must not import $imp"
        fail=1
      fi
    done
  done
done < <(go list -f '{{.ImportPath}} {{join .Imports " "}}' ./...)

[ $fail -eq 0 ] && echo "OK: dependency rules satisfied"
exit $fail
