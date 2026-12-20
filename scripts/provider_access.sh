#!/usr/bin/env bash
# First installation only. Refuse an existing role or directory.
set -euo pipefail
umask 077
: "${PROVIDER_SECRETS:?}" "${PROVIDER_DB_CONTAINER:?}"
[[ "$(id -u)" != 0 && "$PROVIDER_SECRETS" == /* ]]
mkdir -m 700 "$PROVIDER_SECRETS"
for name in bearer password references; do
  openssl rand -hex 32 > "$PROVIDER_SECRETS/$name"
done
psql_owner() {
  docker exec -i "$PROVIDER_DB_CONTAINER" sh -ec '
    exec psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"
  ' sh "$@"
}
psql_owner < "$(dirname "$0")/provider_role.sql"
# psql prompts on stdin without a TTY. Never place plaintext in SQL or argv.
cat "$PROVIDER_SECRETS/password" "$PROVIDER_SECRETS/password" |
  psql_owner -c "SET password_encryption='scram-sha-256'" -c '\password ft_provider' \
    -c 'ALTER ROLE ft_provider LOGIN'
