#!/bin/sh
# Starts Grafana as alasio runs it: provisioned from the image's files, and alerting
# through the Telegram bot TELEGRAM_BOT_TOKEN names, to each user TELEGRAM_ALLOWED_USER_IDS
# lists (comma-separated, as alasio's bot takes them). Grafana's Telegram integration
# sends to one chat, so a contact point has one for each user, made here, where the
# users are known; then Grafana starts as its image starts it. There are two of them, as
# policies.yaml says: one that rings, and says when what it told of is over, and a quiet one.
set -eu

provisioning="$GF_PATHS_PROVISIONING"
# Grafana reads plugins' provisioning too, of which there is none.
mkdir -p "$provisioning/plugins"
cp -R "$(dirname "$0")/provisioning/." "$provisioning"

users=$(printf '%s' "$TELEGRAM_ALLOWED_USER_IDS" | tr ',' ' ')
if [ -z "$users" ]; then
  echo "TELEGRAM_ALLOWED_USER_IDS names no user to alert" >&2
  exit 1
fi

for user in $users; do
  case "$user" in
    *[!0-9]*)
      echo "TELEGRAM_ALLOWED_USER_IDS holds $user, which is not a Telegram user's id" >&2
      exit 1
      ;;
  esac
done

# The contact point $1, whose receivers' uids are $2 and each user's id, quiet if $3 is true.
contact_point() {
  printf '  - orgId: 1\n    name: %s\n    receivers:\n' "$1"
  for user in $users; do
    # The bot's token as Grafana's provisioning reads it from the environment, written nowhere.
    printf '      - uid: %s-%s\n        type: telegram\n        disableResolveMessage: %s\n        settings:\n          bottoken: $TELEGRAM_BOT_TOKEN\n          chatid: "%s"\n' "$2" "$user" "$3" "$user"
    printf '          message: '"'"'{{ template "alasio.telegram" . }}'"'"'\n          parse_mode: None\n          disable_web_page_preview: true\n          disable_notifications: %s\n' "$3"
  done
}

{
  printf 'apiVersion: 1\ncontactPoints:\n'
  contact_point telegram telegram false
  contact_point telegram-quiet quiet true
} >"$provisioning/alerting/contact-points.yaml"

exec /run.sh "$@"
