#!/usr/bin/env bash
# Run from the isolated PC directory containing attention-coordinator/, deps/ and unified-notify/.
set -euo pipefail
umask 077
root=$PWD
p=$root/attention-coordinator
i=$p/integration/hermes_agent
rules=$p/skills/attention-coordinator/SKILL.md
: "${HERMES_SCRATCH:?disposable core and venv}"
[[ ${1:-} =~ ^stage5-[a-z0-9]+$ ]] || exit 2
work=$root/$1
mkdir "$work"
phase() {
  docker run --pull never --rm --network none --read-only --tmpfs /tmp:exec,size=128m \
    --user "$(id -u):$(id -g)" --cap-drop ALL --security-opt=no-new-privileges \
    -v "$root/deps:/usr/local/lib/python3.11/site-packages:ro" -v "$p:/fixture/home/plugins/project:ro" \
    -v "$root/unified-notify:/cli:ro" -v "$work:/stage" -e HOME=/tmp/home \
    -e PYTHONPATH=/fixture/home/plugins/project -e PYTHONDONTWRITEBYTECODE=1 -w /fixture/home/plugins/project python:3.11-slim \
    sh -ec 'mkdir /tmp/home; cp -r /cli /tmp/notify; exec python integration/hermes_agent/cycle.py "$1"' sh "$1"
}
phase collect
(cd "$HERMES_SCRATCH" && bash "$i/run.sh" "$rules" "$work/model" local "$work/input")
phase consume
