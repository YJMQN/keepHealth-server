#!/usr/bin/env bash
# 三仓一键验证：keepHealth（手机端）/ keepHealth-lot（物联网与穿戴端）/ keepHealth-server（Go + PostgreSQL）
# 用法：bash scripts/verify_all.sh
# 可选：设置 TEST_DATABASE_URL 后额外执行真实 PostgreSQL 集成测试。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE="$(cd "$HERE/../.." && pwd)"
REPOS=("$BASE/keepHealth" "$BASE/keepHealth-lot" "$BASE/keepHealth-server")
FAILED=0

run_step() {
  local label="$1"
  shift
  echo "==> $label"
  if "$@"; then
    echo "[OK] $label"
  else
    echo "[FAIL] $label" >&2
    FAILED=1
    return 1
  fi
}

for repo in "${REPOS[@]}"; do
  if [[ ! -d "$repo" ]]; then
    echo "[SKIP] 未找到仓库：$repo"
    continue
  fi
  case "$(basename "$repo")" in
    keepHealth)
      (cd "$repo" && \
        run_step "keepHealth: flutter analyze" flutter analyze && \
        run_step "keepHealth: flutter test" flutter test) || FAILED=1
      ;;
    keepHealth-lot)
      (cd "$repo" && \
        run_step "keepHealth-lot: ArkTS 静态校验" node tools/check_arkts.mjs) || FAILED=1
      (cd "$repo/iot-dart" && \
        run_step "iot-dart: flutter analyze" flutter analyze && \
        run_step "iot-dart: flutter test" flutter test) || FAILED=1
      ;;
    keepHealth-server)
      (cd "$repo" && \
        run_step "keepHealth-server: go vet" go vet ./... && \
        run_step "keepHealth-server: go build" go build ./... && \
        run_step "keepHealth-server: go test" go test ./... -count=1 -race) || FAILED=1
      if [[ -n "${TEST_DATABASE_URL:-}" ]]; then
        (cd "$repo" && \
          run_step "keepHealth-server: PostgreSQL 集成测试" \
            go test -tags=integration ./... -count=1 -race) || FAILED=1
      fi
      ;;
  esac
done

if [[ "$FAILED" -ne 0 ]]; then
  echo "[FAIL] 三仓验证未全部通过" >&2
  exit 1
fi
echo "[PASS] 三仓验证全部通过"
