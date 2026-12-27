#!/usr/bin/env bash
# Apply CI-built application images to an existing, backed-up production stack.
set -euo pipefail
umask 077

compose=(docker compose --env-file "${APP_ENV_FILE:?}")
services=(reporter tracker bot)
check_name="financetracker-migrate-check-${DEPLOY_SHA:?}"
declare -A previous_images image_ids

running_container() {
  "${compose[@]}" ps --quiet "$1"
}

verify_image_tag() {
  test "$(docker image inspect --format '{{.Id}}' "$1")" = "$2"
}

assert_current_main() {
  test "$(git ls-remote --exit-code origin refs/heads/main | cut -f1)" = "$DEPLOY_SHA" ||
    { echo "Refusing to deploy a revision that is no longer main" >&2; return 1; }
}

test -d "${BACKUP_DIR:?}"
test ! -L "$BACKUP_DIR"
exec 9>"$BACKUP_DIR/.deploy.lock"
flock 9
assert_current_main

verify_image_tag "$BOT_IMAGE" "$EXPECTED_BOT_IMAGE_ID"
verify_image_tag "$TRACKER_IMAGE" "$EXPECTED_TRACKER_IMAGE_ID"
verify_image_tag "$REPORTER_IMAGE" "$EXPECTED_REPORTER_IMAGE_ID"
test "$(docker network inspect -f '{{.Internal}}' vpngateway_financetracker)" = true
export BOT_IMAGE="$EXPECTED_BOT_IMAGE_ID" TRACKER_IMAGE="$EXPECTED_TRACKER_IMAGE_ID"
export REPORTER_IMAGE="$EXPECTED_REPORTER_IMAGE_ID"
image_ids=([bot]="$BOT_IMAGE" [tracker]="$TRACKER_IMAGE" [reporter]="$REPORTER_IMAGE")

db_container_id="$(running_container db)"
test -n "$db_container_id"
db_image_ref="$("${compose[@]}" config --images db)"
db_image_id="$(docker inspect --format '{{.Image}}' "$db_container_id")"
verify_image_tag "$db_image_ref" "$db_image_id"
test "$(docker inspect --format '{{.State.Health.Status}}' "$db_container_id")" = healthy

for service in "${services[@]}"; do
  container_id="$(running_container "$service")"
  test -n "$container_id"
  previous_images[$service]="$(docker inspect --format '{{.Image}}' "$container_id")"
done

# Only a rollout from the previous isolated SOCKS network needs a route override.
# Subsequent image rollbacks keep the shared gateway and never need a local proxy image.
previous_proxy_network="$(docker inspect -f '{{range $net, $_ := .NetworkSettings.Networks}}{{println $net}}{{end}}' "$(running_container bot)")"
rollback_compose_file="${COMPOSE_FILE:-$PWD/compose.yml}"
if grep -qx 'financetracker_bot_proxy_internal' <<<"$previous_proxy_network"; then
  test "$(docker network inspect -f '{{.Internal}}' financetracker_bot_proxy_internal)" = true
  rollback_compose_file+=":$PWD/compose.proxy-rollback.yml"
elif ! grep -qx 'vpngateway_financetracker' <<<"$previous_proxy_network"; then
  echo 'Unknown bot proxy network. Refusing unsafe rollout.' >&2
  exit 1
fi

provider=financetracker-provider
provider_enabled=false
if [[ -n "${PROVIDER_SECRETS:-}" && -e "$PROVIDER_SECRETS" ]]; then
  provider_enabled=true
  export PROVIDER_UID="$(id -u)" PROVIDER_GID="$(id -g)"
  test "$PROVIDER_UID" != 0
  test ! -L "$PROVIDER_SECRETS"
  test "$(stat -c '%u:%a' "$PROVIDER_SECRETS")" = "$PROVIDER_UID:700"
  for name in bearer password references; do
    file="$PROVIDER_SECRETS/$name"
    test -f "$file" && test -s "$file" || exit 1
    test ! -L "$file"
    test "$(stat -c '%u:%a' "$file")" = "$PROVIDER_UID:600"
  done
  export PROVIDER_IMAGE="$TRACKER_IMAGE" PROVIDER_NETWORK=personal-gateway-financetracker
  export COMPOSE_FILE="${COMPOSE_FILE:-$PWD/compose.yml}:$PWD/compose.provider.yml"
  rollback_compose_file+=":$PWD/compose.provider.yml"
  "${compose[@]}" config --quiet
  current="$("${compose[@]}" ps --all --quiet "$provider")"
  if [[ -n "$current" ]]; then
    test "$(docker inspect --format '{{.State.Running}}' "$current")" = true
    previous_images[$provider]="$(docker inspect --format '{{.Image}}' "$current")"
  fi
  services+=("$provider")
  image_ids[$provider]="$PROVIDER_IMAGE"
elif [[ -n "${PROVIDER_SECRETS:-}" ]]; then
  active="$(docker ps -q --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME" \
    --filter "label=com.docker.compose.service=$provider")"
  test -z "$active" || { echo "Running provider has no secret directory" >&2; exit 1; }
fi

RESTORE_POSTGRES_IMAGE="$db_image_id" ./scripts/predeploy_backup.sh
assert_current_main

if ! "${compose[@]}" run --rm --no-deps -e 'PGOPTIONS=-c default_transaction_read_only=on' migrate --check; then
  "${compose[@]}" run --rm --no-deps migrate
fi
"${compose[@]}" run --rm --no-deps -e 'PGOPTIONS=-c default_transaction_read_only=on' migrate --check

up_service() {
  "${compose[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 180 "$1"
}

changed=()
rollback_on_failure() {
  status=$?
  trap - EXIT INT TERM
  docker rm "$check_name" >/dev/null 2>&1 || true
  if (( status != 0 && ${#changed[@]} > 0 )); then
    export COMPOSE_FILE="$rollback_compose_file"
    export BOT_IMAGE="${previous_images[bot]}" TRACKER_IMAGE="${previous_images[tracker]}"
    export REPORTER_IMAGE="${previous_images[reporter]}"
    for ((i=${#changed[@]}-1; i>=0; i--)); do
      service="${changed[i]}"
      if [[ "$service" = "$provider" ]]; then
        if [[ -z "${previous_images[$provider]:-}" ]]; then
          "${compose[@]}" rm -fs "$provider" || echo 'Provider cleanup failed' >&2
          continue
        fi
        export PROVIDER_IMAGE="${previous_images[$provider]}"
      fi
      if up_service "$service" && test "$(docker inspect --format '{{.Image}}' "$(running_container "$service")")" = "${previous_images[$service]}"; then
        printf 'Restored previous image for %s\n' "$service"
      else
        printf 'Could not restore previous image for %s\n' "$service" >&2
      fi
    done
  fi
  exit "$status"
}
trap rollback_on_failure EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

assert_current_main
for service in "${services[@]}"; do
  changed+=("$service")
  up_service "$service"
  container_id="$(running_container "$service")"
  test "$(docker inspect --format '{{.Image}}' "$container_id")" = "${image_ids[$service]}"
  test "$(docker inspect --format '{{.State.Health.Status}}' "$container_id")" = healthy
done

test "$(running_container db)" = "$db_container_id"
test "$(docker inspect --format '{{.State.Health.Status}}' "$db_container_id")" = healthy

"${compose[@]}" run --name "$check_name" --no-deps -e 'PGOPTIONS=-c default_transaction_read_only=on' migrate --check
check_image_id="$(docker inspect --format '{{.Image}}' "$check_name")"
test "$check_image_id" = "$TRACKER_IMAGE"
docker rm "$check_name" >/dev/null

if [[ "$provider_enabled" = true ]]; then
  bindings="$(docker port "$(running_container "$provider")")"
  test -z "$bindings"
  test "$(docker network inspect -f '{{.Internal}}' "$PROVIDER_NETWORK")" = true
  docker run --rm -i --pull never --network "$PROVIDER_NETWORK" \
    --user "$PROVIDER_UID:$PROVIDER_GID" --read-only --cap-drop ALL --security-opt no-new-privileges \
    -v "$PROVIDER_SECRETS/bearer:/run/secrets/bearer:ro" --entrypoint python "$PROVIDER_IMAGE" - < tests/check_provider.py
fi

{
  printf 'ACTUAL_PROVIDER_IMAGE_ID=%s\n' "${image_ids[$provider]:-disabled}"
  printf 'ACTUAL_BOT_IMAGE_ID=%s\n' "$BOT_IMAGE"
  printf 'ACTUAL_TRACKER_IMAGE_ID=%s\n' "$TRACKER_IMAGE"
  printf 'ACTUAL_REPORTER_IMAGE_ID=%s\n' "$REPORTER_IMAGE"
  printf 'ACTUAL_MIGRATE_IMAGE_ID=%s\n' "$check_image_id"
  printf 'ACTUAL_DB_IMAGE_REF=%s\n' "$db_image_ref"
  printf 'ACTUAL_DB_IMAGE_ID=%s\n' "$db_image_id"
} >> "${GITHUB_ENV:?}"
trap - EXIT INT TERM
