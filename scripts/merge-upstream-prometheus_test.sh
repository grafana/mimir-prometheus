#!/usr/bin/env bash
#
# Description: Regression tests for scripts/merge-upstream-prometheus.sh.
#
# Builds throwaway git repositories simulating upstream prometheus/prometheus
# merges into mimir-prometheus and asserts exit codes, resulting trees, and
# conflict handling. Run from anywhere; exits non-zero if any case fails.

set -uo pipefail

script="$(cd "$(dirname "$0")" && pwd)/merge-upstream-prometheus.sh"
tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

failures=0
total=0

pass() {
  echo "PASS: $1"
}

fail() {
  echo "FAIL: $1: $2" >&2
  failures=$((failures + 1))
}

init_repo() {
  local dir="$1"
  mkdir -p "${dir}"
  (
    cd "${dir}"
    git init -q -b main
    git config user.name "test"
    git config user.email "test@example.com"
    git config commit.gpgsign false

    mkdir -p web/ui/mantine-ui/src/promql/tools web/ui/react-app .github/workflows pkg
    cat > web/ui/ui.go <<'EOF'
package ui
// v1
EOF
    cat > web/ui/assets_embed.go <<'EOF'
//go:build builtinassets

package ui
// embed v1
EOF
    echo "lock v1" > web/ui/pnpm-lock.yaml
    echo "app v1" > web/ui/mantine-ui/app.ts
    echo "module tools" > web/ui/mantine-ui/src/promql/tools/go.mod
    echo "legacy v1" > web/ui/react-app/old.ts
    echo "buf-lint v1" > .github/workflows/buf-lint.yml
    echo "repo-sync v1" > .github/workflows/repo_sync.yml
    echo "ci v1" > .github/workflows/ci.yml
    cat > go.work <<'EOF'
go 1.26.10

use (
	.
	./compliance
	./internal/tools
	./web/ui/mantine-ui/src/promql/tools
)
EOF
    echo "package pkg // v1" > pkg/a.go
    git add .
    git commit -q -m "upstream init"

    git checkout -q -b fork
    git rm -rfq -- web/ui ':!web/ui/ui.go' ':!web/ui/assets_embed.go' .github/workflows/buf-lint.yml .github/workflows/repo_sync.yml
    cat > go.work <<'EOF'
go 1.26.10

use (
	.
	./compliance
	./internal/tools
)
EOF
    git add go.work
    git commit -q -m "fork drops web/ui and workflows"
  )
}

# Case 1: modify/delete + new files + rename/delete in dropped paths, plus
# upstream updates to web/ui/ui.go, pkg/a.go, and go.work Go version + adjacent
# new module (which would conflict with a plain git merge).
case_clean_drop_and_gowork_conflict() {
  total=$((total + 1))
  local name="modify/delete, new files, workflow drops, and go.work adjacent conflict"
  local dir="${tmpdir}/case1"
  init_repo "${dir}"

  (
    cd "${dir}"
    git checkout -q main
    cat > web/ui/ui.go <<'EOF'
package ui
// v2
EOF
    cat > web/ui/assets_embed.go <<'EOF'
//go:build builtinassets

package ui
// embed v2
EOF
    echo "lock v2" > web/ui/pnpm-lock.yaml
    echo "app v2" > web/ui/mantine-ui/app.ts
    echo "new file" > web/ui/mantine-ui/new.ts
    echo "top level" > web/ui/new-config.json
    git mv web/ui/react-app/old.ts web/ui/react-app/renamed.ts
    echo "buf-lint v2" > .github/workflows/buf-lint.yml
    echo "repo-sync v2" > .github/workflows/repo_sync.yml
    echo "package pkg // v2" > pkg/a.go
    cat > go.work <<'EOF'
go 1.27.0

use (
	.
	./compliance
	./internal/tools
	./newmod
	./web/ui/mantine-ui/src/promql/tools
)
EOF
    git add -A
    git commit -q -m "upstream changes"

    git checkout -q fork
    # Run from a subdirectory to verify repo-root resolution.
    cd pkg
    "${script}" main >/dev/null 2>&1
  )
  local rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    fail "${name}" "expected exit 0, got ${rc}"
    return
  fi

  local tree
  tree="$(git -C "${dir}" ls-tree -r --name-only HEAD)"
  if echo "${tree}" | grep -E '^web/ui/' | grep -vxE 'web/ui/(ui|assets_embed)\.go' | grep -q .; then
    fail "${name}" "unexpected web/ui files remained: ${tree}"
    return
  fi
  if echo "${tree}" | grep -qE '^\.github/workflows/(buf-lint|repo_sync)\.yml$'; then
    fail "${name}" "dropped workflow reappeared: ${tree}"
    return
  fi
  if ! grep -q '// v2' "${dir}/web/ui/ui.go"; then
    fail "${name}" "web/ui/ui.go did not receive upstream update"
    return
  fi
  if ! grep -q '// embed v2' "${dir}/web/ui/assets_embed.go"; then
    fail "${name}" "web/ui/assets_embed.go did not receive upstream update"
    return
  fi
  if ! grep -q 'go 1.27.0' "${dir}/go.work" || ! grep -q './newmod' "${dir}/go.work"; then
    fail "${name}" "go.work missed upstream updates"
    return
  fi
  if grep -q 'web/ui/mantine-ui/src/promql/tools' "${dir}/go.work"; then
    fail "${name}" "go.work still lists dropped UI tools module"
    return
  fi
  if [[ "$(git -C "${dir}" rev-list --parents -n 1 HEAD | wc -w)" -ne 3 ]]; then
    fail "${name}" "HEAD is not a 2-parent merge commit"
    return
  fi
  pass "${name}"
}

# Case 2: real conflict in Go code alongside dropped web/ui conflicts must exit 2
# and leave ONLY the real Go conflict unmerged.
case_real_conflict_preserved() {
  total=$((total + 1))
  local name="real Go conflict exits 2 while cleaning web/ui conflicts"
  local dir="${tmpdir}/case2"
  init_repo "${dir}"

  (
    cd "${dir}"
    git checkout -q fork
    echo "package pkg // fork" > pkg/a.go
    git add pkg/a.go
    git commit -q -m "fork change pkg/a.go"

    git checkout -q main
    echo "package pkg // upstream" > pkg/a.go
    echo "lock v2" > web/ui/pnpm-lock.yaml
    echo "new file" > web/ui/mantine-ui/new.ts
    git add -A
    git commit -q -m "upstream conflict + ui"

    git checkout -q fork
    "${script}" main >/dev/null 2>&1
  )
  local rc=$?
  if [[ "${rc}" -ne 2 ]]; then
    fail "${name}" "expected exit 2, got ${rc}"
    return
  fi

  local unmerged
  unmerged="$(git -C "${dir}" diff --name-only --diff-filter=U)"
  if [[ "${unmerged}" != "pkg/a.go" ]]; then
    fail "${name}" "expected only pkg/a.go unmerged, got: ${unmerged}"
    return
  fi
  if [[ -e "${dir}/web/ui/pnpm-lock.yaml" || -e "${dir}/web/ui/mantine-ui/new.ts" ]]; then
    fail "${name}" "dropped web/ui files were left in working tree"
    return
  fi
  pass "${name}"
}

# Case 3: UI-only upstream commits (empty tree diff after dropping web/ui) still
# produce a valid 2-parent merge commit advancing ancestry.
case_ui_only_sync() {
  total=$((total + 1))
  local name="UI-only upstream commit creates clean merge commit"
  local dir="${tmpdir}/case3"
  init_repo "${dir}"

  (
    cd "${dir}"
    git checkout -q main
    echo "lock v2" > web/ui/pnpm-lock.yaml
    echo "app v2" > web/ui/mantine-ui/app.ts
    git add -A
    git commit -q -m "upstream ui only"

    git checkout -q fork
    "${script}" main >/dev/null 2>&1
  )
  local rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    fail "${name}" "expected exit 0, got ${rc}"
    return
  fi
  if ! git -C "${dir}" merge-base --is-ancestor main HEAD; then
    fail "${name}" "upstream commit is not an ancestor of HEAD"
    return
  fi
  if [[ -n "$(git -C "${dir}" diff --name-only HEAD~1 HEAD)" ]]; then
    fail "${name}" "expected empty tree diff for UI-only sync"
    return
  fi
  pass "${name}"
}

# Case 4: --no-commit stages the clean merge without committing.
case_no_commit_flag() {
  total=$((total + 1))
  local name="--no-commit leaves clean merge uncommitted"
  local dir="${tmpdir}/case4"
  init_repo "${dir}"

  (
    cd "${dir}"
    git checkout -q main
    echo "lock v2" > web/ui/pnpm-lock.yaml
    echo "package pkg // v2" > pkg/a.go
    git add -A
    git commit -q -m "upstream changes"

    git checkout -q fork
    "${script}" --no-commit main >/dev/null 2>&1
  )
  local rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    fail "${name}" "expected exit 0, got ${rc}"
    return
  fi
  if ! git -C "${dir}" rev-parse --verify -q MERGE_HEAD >/dev/null; then
    fail "${name}" "expected MERGE_HEAD to still exist"
    return
  fi
  if [[ -n "$(git -C "${dir}" diff --name-only --diff-filter=U)" ]]; then
    fail "${name}" "expected zero unmerged files"
    return
  fi
  pass "${name}"
}

# Case 5: upstream itself removes promql/tools from go.work alongside an edit
# that conflicts with fork's go.work — must still resolve cleanly and stage.
case_gowork_upstream_drops_tools() {
  total=$((total + 1))
  local name="go.work conflict when upstream also drops UI tools"
  local dir="${tmpdir}/case5"
  init_repo "${dir}"

  (
    cd "${dir}"
    git checkout -q main
    cat > go.work <<'EOF'
go 1.27.0

use (
	.
	./compliance
	./internal/tools
	./extra
)
EOF
    git add go.work
    git commit -q -m "upstream drops tools and adds extra"

    git checkout -q fork
    "${script}" main >/dev/null 2>&1
  )
  local rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    fail "${name}" "expected exit 0, got ${rc}"
    return
  fi
  if ! grep -q './extra' "${dir}/go.work"; then
    fail "${name}" "go.work missed ./extra"
    return
  fi
  pass "${name}"
}

# Case 6: invalid ref exits 1 (not 2).
case_invalid_ref_exits_1() {
  total=$((total + 1))
  local name="invalid ref exits 1"
  local dir="${tmpdir}/case6"
  init_repo "${dir}"

  (
    cd "${dir}"
    git checkout -q fork
    "${script}" nonexistent-ref >/dev/null 2>&1
  )
  local rc=$?
  if [[ "${rc}" -ne 1 ]]; then
    fail "${name}" "expected exit 1, got ${rc}"
    return
  fi
  pass "${name}"
}

# Case 7: second consecutive merge after an earlier merge still resolves
# modify/delete and rename/delete in dropped paths cleanly.
case_second_consecutive_merge() {
  total=$((total + 1))
  local name="second consecutive merge resolves subsequent UI renames and edits"
  local dir="${tmpdir}/case7"
  init_repo "${dir}"

  (
    cd "${dir}"
    git checkout -q main
    echo "lock v2" > web/ui/pnpm-lock.yaml
    echo "package pkg // v2" > pkg/a.go
    git add -A
    git commit -q -m "upstream round 1"

    git checkout -q fork
    "${script}" main >/dev/null 2>&1

    git checkout -q main
    git mv web/ui/mantine-ui/app.ts web/ui/mantine-ui/app_v2.ts
    echo "lock v3" > web/ui/pnpm-lock.yaml
    echo "package pkg // v3" > pkg/a.go
    git add -A
    git commit -q -m "upstream round 2"

    git checkout -q fork
    "${script}" main >/dev/null 2>&1
  )
  local rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    fail "${name}" "expected exit 0, got ${rc}"
    return
  fi
  if git -C "${dir}" ls-tree -r --name-only HEAD | grep -E '^web/ui/' | grep -vxE 'web/ui/(ui|assets_embed)\.go' | grep -q .; then
    fail "${name}" "dropped web/ui files reappeared on second merge"
    return
  fi
  if ! grep -q '// v3' "${dir}/pkg/a.go"; then
    fail "${name}" "pkg/a.go missed round 2 update"
    return
  fi
  pass "${name}"
}

case_clean_drop_and_gowork_conflict
case_real_conflict_preserved
case_ui_only_sync
case_no_commit_flag
case_gowork_upstream_drops_tools
case_invalid_ref_exits_1
case_second_consecutive_merge

echo "Ran ${total} tests, ${failures} failed."
if [[ "${failures}" -ne 0 ]]; then
  exit 1
fi
