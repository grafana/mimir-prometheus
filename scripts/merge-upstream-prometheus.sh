#!/usr/bin/env bash
#
# Description: Merge an upstream prometheus/prometheus commit into
# mimir-prometheus while automatically keeping fork-dropped paths (Web UI /
# pnpm files and unused upstream workflows) deleted and keeping go.work synced.
#
# Usage:
#   scripts/merge-upstream-prometheus.sh [--no-commit] <upstream-ref>
#
# Exit codes:
#   0 - Merge succeeded (and was committed unless --no-commit was given).
#   2 - Merge has genuine unresolved conflicts outside the dropped paths.
#       The repository is left in the conflicted merge state so conflicts can
#       be inspected or resolved manually.
#   1 - Usage error or unexpected git failure.

set -euo pipefail

no_commit=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-commit)
      no_commit=true
      shift
      ;;
    -h|--help)
      sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    --)
      shift
      break
      ;;
    -*)
      echo "Error: unknown option: $1" >&2
      exit 1
      ;;
    *)
      break
      ;;
  esac
done

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 [--no-commit] <upstream-ref>" >&2
  exit 1
fi

upstream_ref="$1"

repo_root="$(git rev-parse --show-toplevel)"
cd "${repo_root}"

if ! git rev-parse --verify -q "${upstream_ref}^{commit}" >/dev/null; then
  echo "Error: unknown upstream commit: ${upstream_ref}" >&2
  exit 1
fi

if git merge-base --is-ancestor "${upstream_ref}" HEAD; then
  echo "Already up to date."
  exit 0
fi

# Paths intentionally dropped in mimir-prometheus. Standard git pathspecs keep
# web/ui/ui.go (imported by web/web.go) and web/ui/assets_embed.go (build-tagged
# builtinassets; sole importer of github.com/prometheus/common/assets so go.mod
# and go.sum stay identical to upstream) while dropping the Web UI / pnpm files
# and fork-deleted upstream GitHub Actions workflows.
drop_paths=(
  'web/ui'
  ':!web/ui/ui.go'
  ':!web/ui/assets_embed.go'
  '.github/workflows/approve-workflows.yml'
  '.github/workflows/buf-lint.yml'
  '.github/workflows/container_description.yml'
  '.github/workflows/repo_sync.yml'
)

merge_rc=0
git merge --no-commit --no-ff "${upstream_ref}" || merge_rc=$?

# Distinguish a real git failure (e.g. dirty tree) from a merge in progress.
if ! git rev-parse --verify -q MERGE_HEAD >/dev/null; then
  echo "Error: git merge failed without starting a merge (exit code ${merge_rc})." >&2
  exit 1
fi

# Resolve modify/delete and rename/delete conflicts inside dropped paths, and
# remove any newly added upstream files under dropped directories.
git rm -rf --quiet --ignore-unmatch -- "${drop_paths[@]}"

# Keep go.work synced with upstream, minus the dropped UI tools submodule.
gowork_changed=false
if git diff --name-only --diff-filter=U -- go.work | grep -q .; then
  git checkout --theirs -- go.work
  gowork_changed=true
fi
if [[ -f go.work ]] && grep -qE '^[[:space:]]*\./web/ui/mantine-ui/src/promql/tools[[:space:]]*$' go.work; then
  tmp_gowork="$(mktemp)"
  trap 'rm -f "${tmp_gowork}"' EXIT
  grep -vE '^[[:space:]]*\./web/ui/mantine-ui/src/promql/tools[[:space:]]*$' go.work > "${tmp_gowork}"
  mv "${tmp_gowork}" go.work
  trap - EXIT
  gowork_changed=true
fi
if [[ "${gowork_changed}" == true ]]; then
  git add go.work
fi

unmerged="$(git diff --name-only --diff-filter=U)"
if [[ -n "${unmerged}" ]]; then
  echo "Merge conflicts remain in non-dropped files:" >&2
  echo "${unmerged}" >&2
  exit 2
fi

if [[ "${no_commit}" == true ]]; then
  exit 0
fi

git commit --no-edit
