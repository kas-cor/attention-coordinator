#!/usr/bin/env bash
# Run from disposable scratch containing core/ and venv/. No fallback outside bwrap.
set -euo pipefail
umask 077
rules=${1:?rules file}; out=${2:?new output directory}; mode=${3:?scripted or local}
shift 3
sandbox=(--unshare-all --die-with-parent --new-session --ro-bind /usr /usr --symlink usr/lib /lib --symlink usr/lib /lib64 --proc /proc --dev /dev --tmpfs /tmp --clearenv --setenv HOME /tmp/home --setenv HERMES_HOME /tmp/home/.hermes --setenv PATH /usr/bin --setenv PYTHONPATH /core --setenv LANG C.UTF-8 --dir /tmp/home --chdir /tmp/home --ro-bind "$PWD/core" /core --ro-bind "$PWD/venv" /venv --ro-bind "$(dirname "$0")/harness.py" /harness.py --ro-bind "$rules" /rules)
case "$mode" in
  local)
    bin=${LLAMA_DIR:?path to CPU llama-server bundle}
    weights=${GGUF_DIR:?path to cached split GGUF directory}
    sandbox+=(--ro-bind "$bin" /llama)
    for i in 1 2; do
      name=Qwen4-35B-A3B-QUASAR-IQ2_XXS-0000$i-of-00002.gguf
      sandbox+=(--ro-bind "$(realpath -e "$weights/$name")" "/$name")
    done;;
  scripted) ;;
  *) exit 2;;
esac
if (( $# )); then
  if [[ $mode == local && -d $1 ]]; then
    for label in silent info question proposal injection; do
      sandbox+=(--ro-bind "$1/$label.json" "/batch/$label.json")
    done
  else
    sandbox+=(--ro-bind "$1" /artifact)
  fi
  if (( $# == 2 )) && [[ $mode == scripted ]]; then sandbox+=(--ro-bind "$2" /replay); elif (( $# != 1 )) || [[ $mode == scripted ]]; then exit 2; fi
fi
mkdir "$out"
exec timeout 900 bwrap "${sandbox[@]}" --bind "$out" /out /venv/bin/python -B /harness.py "$mode"
