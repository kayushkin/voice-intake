#!/usr/bin/env bash
# Builds speech-server at this checkout's commit on another machine, one with a
# graphics card, and restarts it there. deploy.sh runs this when
# ~/.config/speech-server/remote.env exists, which sets
#   SPEECH_SERVER_REMOTE_HOST       an ssh destination
#   SPEECH_SERVER_REMOTE_DIRECTORY  a folder there that holds build.env
#                                   (CGO_CFLAGS, CGO_LDFLAGS and a PATH with Go)
#                                   and is where the binary goes
# The unit there, speech-server.service, is that machine's own setup: a system
# service (restarted with sudo) or the user's own.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${SPEECH_SERVER_REMOTE_HOST:?}" "${SPEECH_SERVER_REMOTE_DIRECTORY:?}"
revision="$(git rev-parse HEAD)"
# Run there first: names the systemctl that has the unit. It holds no single
# quote, because it also travels in a pair of them.
find_unit='export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
if systemctl cat speech-server.service >/dev/null 2>&1; then unit_control="sudo -n systemctl"; else unit_control="systemctl --user"; fi
address="$($unit_control show -p Environment --value speech-server.service | tr " " "\n" | sed -n "s/^SPEECH_SERVER_ADDR=//p")"'
remote() { ssh -o BatchMode=yes -o ConnectTimeout=15 "$SPEECH_SERVER_REMOTE_HOST" "$@"; }

# The build there takes minutes when that machine is busy, so a server whose own
# folder is the same at both commits is left running. A change in llm-bridge
# alone does not count: run this with SPEECH_SERVER_REBUILD=1 to carry one over.
running="$(remote "$find_unit"'
  curl -sf --max-time 10 "http://$address/health"' | sed -n 's/.*"built_revision":"\([0-9a-f]*\)".*/\1/p' || true)"
if [ -z "${SPEECH_SERVER_REBUILD:-}" ] && [ -n "$running" ] && git cat-file -e "$running^{commit}" 2>/dev/null &&
  git diff --quiet "$running" HEAD -- speech-server ':!speech-server/deploy-remote.sh'; then
  echo "    it runs $running, whose speech-server is the same: left as it is"
  exit 0
fi

# Only committed files travel, so the binary there is the commit it names.
remote "mkdir -p '$SPEECH_SERVER_REMOTE_DIRECTORY/build/voice-intake' '$SPEECH_SERVER_REMOTE_DIRECTORY/build/llm-bridge'"
git archive HEAD speech-server | remote "tar -x -C '$SPEECH_SERVER_REMOTE_DIRECTORY/build/voice-intake'"
git -C ../llm-bridge archive HEAD | remote "tar -x -C '$SPEECH_SERVER_REMOTE_DIRECTORY/build/llm-bridge'"
remote bash -s -- "$SPEECH_SERVER_REMOTE_DIRECTORY" "$revision" "'$find_unit'" <<'REMOTE'
set -euo pipefail
directory="$1" revision="$2"
eval "$3"
set -a; . "$directory/build.env"; set +a
cd "$directory/build/voice-intake/speech-server"
go build -buildvcs=false -ldflags "-X main.builtRevision=$revision" -o "$directory/speech-server.new" .
mv "$directory/speech-server.new" "$directory/speech-server"
$unit_control restart speech-server.service
# Loading the libraries and the model from a busy disk took 3 minutes once.
for attempt in $(seq 1 300); do
  curl -sf "http://$address/health" >/dev/null && break
  sleep 1
done
curl -sfS "http://$address/health"
REMOTE
