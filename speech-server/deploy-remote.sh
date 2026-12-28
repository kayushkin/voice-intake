#!/usr/bin/env bash
# Builds speech-server at this checkout's commit on another machine, one with a
# graphics card, and restarts it there. deploy.sh runs this when
# ~/.config/speech-server/remote.env exists, which sets
#   SPEECH_SERVER_REMOTE_HOST       an ssh destination
#   SPEECH_SERVER_REMOTE_DIRECTORY  a folder there that holds build.env
#                                   (CGO_CFLAGS, CGO_LDFLAGS and a PATH with Go)
#                                   and is where the binary goes
# The unit there, speech-server.service, is that machine's own setup.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${SPEECH_SERVER_REMOTE_HOST:?}" "${SPEECH_SERVER_REMOTE_DIRECTORY:?}"
revision="$(git rev-parse HEAD)"
remote() { ssh -o BatchMode=yes -o ConnectTimeout=15 "$SPEECH_SERVER_REMOTE_HOST" "$@"; }

# Only committed files travel, so the binary there is the commit it names.
remote "mkdir -p '$SPEECH_SERVER_REMOTE_DIRECTORY/build/voice-intake' '$SPEECH_SERVER_REMOTE_DIRECTORY/build/llm-bridge'"
git archive HEAD speech-server | remote "tar -x -C '$SPEECH_SERVER_REMOTE_DIRECTORY/build/voice-intake'"
git -C ../llm-bridge archive HEAD | remote "tar -x -C '$SPEECH_SERVER_REMOTE_DIRECTORY/build/llm-bridge'"
remote bash -s -- "$SPEECH_SERVER_REMOTE_DIRECTORY" "$revision" <<'REMOTE'
set -euo pipefail
directory="$1" revision="$2"
set -a; . "$directory/build.env"; set +a
cd "$directory/build/voice-intake/speech-server"
go build -buildvcs=false -ldflags "-X main.builtRevision=$revision" -o "$directory/speech-server.new" .
mv "$directory/speech-server.new" "$directory/speech-server"
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
systemctl --user restart speech-server.service
address="$(systemctl --user show -p Environment --value speech-server.service | tr ' ' '\n' | sed -n 's/^SPEECH_SERVER_ADDR=//p')"
# Loading the libraries and the model from a busy disk took 3 minutes once.
for attempt in $(seq 1 300); do
  curl -sf "http://$address/health" >/dev/null && break
  sleep 1
done
curl -sfS "http://$address/health"
REMOTE
