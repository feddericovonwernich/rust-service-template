#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
HOOK="$ROOT/.githooks/pre-commit"
QUALITY_WORKFLOW="$ROOT/.github/workflows/quality.yml"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}
liquid_open='{'
if grep -Fq "$liquid_open$liquid_open" "$ROOT/scripts/verify-template"; then
  fail 'verify-template contains unescaped Liquid syntax that breaks cargo-generate'
fi
grep -Fq 'generate-template: true' "$QUALITY_WORKFLOW" ||
  fail 'quality workflow does not request generated-service checks'

grep -Fqx 'name = "{{ service_slug }}"' "$ROOT/Cargo.lock" ||
  fail 'Cargo.lock root package name is not templated'

make_fake_git() {
  local bin=$1
  mkdir -p "$bin"
  cat > "$bin/git" <<'SCRIPT'
#!/usr/bin/env bash
set -euo pipefail

case $1 in
  rev-parse)
    [[ ${2-} == --show-toplevel ]]
    printf '%s\n' "$SERVICE_ROOT"
    ;;
  clone)
    printf '%s\n' "$*" > "$CLONE_CALL"
    [[ ${FAIL_CLONE-} != 1 ]] || exit 1
    destination=${!#}
    printf '%s\n' "$destination" > "$CLONE_DESTINATION"
    mkdir -p "$destination/scripts"
    cat > "$destination/scripts/quality-gate" <<'GATE'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$1" "$2" > "$GATE_CALL"
GATE
    chmod +x "$destination/scripts/quality-gate"
    ;;
  *)
    exit 1
    ;;
esac
SCRIPT
  chmod +x "$bin/git"
}

expect_failure() {
  if "$@"; then
    fail "expected failure: $*"
  fi
}

bin="$TMP/bin"
service="$TMP/service"
mkdir -p "$service"
make_fake_git "$bin"

expect_failure env PATH="$bin:$PATH" SERVICE_ROOT="$service" FAIL_CLONE=1 \
  CLONE_CALL="$TMP/clone-call" CLONE_DESTINATION="$TMP/clone-destination" \
  GATE_CALL="$TMP/gate-call" "$HOOK"
[[ ! -e $TMP/gate-call ]] || fail 'gate ran after central clone failure'

PATH="$bin:$PATH" SERVICE_ROOT="$service" CLONE_CALL="$TMP/clone-call" \
  CLONE_DESTINATION="$TMP/clone-destination" GATE_CALL="$TMP/gate-call" "$HOOK"
expected_clone="clone --depth 1 --branch main https://github.com/feddericovonwernich/rust-service-workflows.git"
grep -Fqx "$expected_clone $(cat "$TMP/clone-destination")" "$TMP/clone-call" ||
  fail 'central clone command changed'
mapfile -t gate_call < "$TMP/gate-call"
[[ ${gate_call[0]} == "$service" ]] || fail 'gate did not receive service root'
[[ ${gate_call[1]} == */quality-evidence.json ]] || fail 'gate did not receive temporary evidence path'
[[ ! -e $(cat "$TMP/clone-destination") ]] || fail 'central checkout was not removed'

generated_parent="$TMP/generated"
mkdir -p "$generated_parent"
cargo generate --path "$ROOT" --destination "$generated_parent" --name inventory-api \
  --define service_name=inventory-api \
  --define service_slug=inventory-api \
  --define repository_owner=feddericovonwernich
generated="$generated_parent/inventory-api"
cargo metadata --no-deps --format-version 1 --locked --manifest-path "$generated/Cargo.toml" \
  > "$TMP/metadata.json" || fail 'generated service Cargo manifest is invalid'
mutation_workflow="$generated/.github/workflows/mutation.yml"
[[ -f $mutation_workflow ]] || fail 'generated service omitted the manual mutation workflow'
grep -Fq 'workflow_dispatch:' "$mutation_workflow" ||
  fail 'generated mutation workflow is not manually triggered'
if grep -Eq '^[[:space:]]*(pull_request|push):' "$mutation_workflow"; then
  fail 'generated mutation workflow runs automatically'
fi
grep -Fq 'rust-service-workflows/.github/workflows/mutation.yml@main' "$mutation_workflow" ||
  fail 'generated mutation workflow does not call central workflow main'
printf '%s\n' 'template packaging tests passed'
