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
cargo metadata --no-deps --format-version 1 --locked --manifest-path "$ROOT/Cargo.toml" \
  > "$TMP/template-metadata.json" || fail 'template Cargo manifest is invalid'
jq -e '.packages[] | select(.name == "rust-template")' "$TMP/template-metadata.json" >/dev/null ||
  fail 'template package name is incorrect'
if grep -Fq 'generate-template: true' "$QUALITY_WORKFLOW"; then
  fail 'quality workflow does not check the template directly'
fi
grep -Fq 'bash tests/template-packaging.sh' "$QUALITY_WORKFLOW" ||
  fail 'quality workflow omits template packaging checks'
if grep -Fq "github.repository != 'feddericovonwernich/rust-service-template'" "$ROOT/.github/workflows/publish-image.yml"; then
  fail 'image workflow skips the template'
fi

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
    cat > "$destination/scripts/run-quality" <<'GATE'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$1" "$2" > "$GATE_CALL"
GATE
    chmod +x "$destination/scripts/run-quality"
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
expected_clone="clone --depth 1 --branch main https://github.com/feddericovonwernich/service-workflows.git"
grep -Fqx "$expected_clone $(cat "$TMP/clone-destination")" "$TMP/clone-call" ||
  fail 'central clone command changed'
mapfile -t gate_call < "$TMP/gate-call"
[[ ${gate_call[0]} == "$service" ]] || fail 'gate did not receive service root'
[[ ${gate_call[1]} == */quality-evidence.json ]] || fail 'gate did not receive temporary evidence path'
[[ ! -e $(cat "$TMP/clone-destination") ]] || fail 'central checkout was not removed'

generated_parent="$TMP/generated"
mkdir -p "$generated_parent"
cargo generate --path "$ROOT" --destination "$generated_parent" --name inventory-api \
  --define service_name=inventory-service \
  --define service_slug=inventory-api \
  --define repository_owner=example-owner
generated="$generated_parent/inventory-api"
cargo metadata --no-deps --format-version 1 --locked --manifest-path "$generated/Cargo.toml" \
  > "$TMP/metadata.json" || fail 'generated service Cargo manifest is invalid'
jq -e '.packages[] | select(.name == "inventory-api" and .description == "inventory-service" and .repository == "https://github.com/example-owner/inventory-api")' \
  "$TMP/metadata.json" >/dev/null || fail 'generated package metadata was not personalized'
grep -Fqx 'name = "inventory-api"' "$generated/Cargo.lock" ||
  fail 'generated lockfile package name was not personalized'
grep -Fq '/target/release/inventory-api /usr/local/bin/service' "$generated/Dockerfile" ||
  fail 'generated image binary was not personalized'
grep -Fq '"inventory-api".to_owned()' "$generated/src/config.rs" ||
  fail 'generated default identity was not personalized'
jq -e '.info.title == "inventory-api"' "$generated/tests/fixtures/openapi/previous.json" >/dev/null ||
  fail 'generated contract fixture was not personalized'
if grep -Fq 'generate-template: true' "$generated/.github/workflows/quality.yml"; then
  fail 'generated service does not use direct root quality checks'
fi
mutation_workflow="$generated/.github/workflows/mutation.yml"
[[ -f $mutation_workflow ]] || fail 'generated service omitted the manual mutation workflow'
grep -Fq 'workflow_dispatch:' "$mutation_workflow" ||
  fail 'generated mutation workflow is not manually triggered'
if grep -Eq '^[[:space:]]*(pull_request|push):' "$mutation_workflow"; then
  fail 'generated mutation workflow runs automatically'
fi
grep -Fq 'service-workflows/.github/workflows/mutation.yml@main' "$mutation_workflow" ||
  fail 'generated mutation workflow does not call central workflow main'
printf '%s\n' 'template packaging tests passed'
