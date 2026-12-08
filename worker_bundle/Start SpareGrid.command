#!/bin/bash
set -eu
umask 077
allow_builds=0
if [ "${1:-}" = "--with-c-builds" ]; then
  allow_builds=1
fi
cd "$(dirname "$0")"

state="$HOME/Library/Application Support/SpareGrid"
credentials="$state/worker.json"
mkdir -p "$state"

if ! python3 -c 'import sys; assert sys.version_info >= (3, 10)' >/dev/null 2>&1; then
  printf 'Python 3.10 or newer is required. Install it, then reopen this file.\n'
  exit 1
fi

if [ ! -f "$credentials" ]; then
  printf 'Coordinator URL (HTTPS, or localhost for a local demo): '
  IFS= read -r SPAREGRID_URL
  export SPAREGRID_URL
  python3 - <<'PY'
import os
from urllib.parse import urlsplit
url = urlsplit(os.environ["SPAREGRID_URL"])
local = url.hostname in ("localhost", "127.0.0.1", "::1")
if not url.hostname or url.username or url.password or url.query or url.fragment:
    raise SystemExit("Enter a coordinator URL without credentials, queries, or fragments.")
if url.scheme != "https" and not (url.scheme == "http" and local):
    raise SystemExit("Use HTTPS for a remote coordinator.")
PY
  printf 'Name for this computer: '
  IFS= read -r worker_name
  python3 compute_api.py pair "$worker_name" --credentials "$credentials"
fi

python=python3
if [ -x "$state/python/bin/python" ]; then
  python="$state/python/bin/python"
fi
if ! "$python" -c 'import PIL' >/dev/null 2>&1; then
  printf 'Install Pillow in a private environment to allow image jobs? [y/N] '
  IFS= read -r images
  case "$images" in
    y|Y|yes|YES)
      python3 -m venv "$state/python"
      python="$state/python/bin/python"
      "$python" -m pip install Pillow
      ;;
  esac
fi

if [ "$allow_builds" -eq 1 ]; then
  if ! docker info >/dev/null 2>&1; then
    printf 'Start Docker before enabling C builds. Use Start SpareGrid.command for file and image jobs.\n'
    exit 1
  fi
  printf 'Allow paired pool jobs to compile C in a restricted Docker container? [y/N] '
  IFS= read -r choice
  case "$choice" in
    y|Y|yes|YES)
      docker build -f Dockerfile.compiler -t sparegrid-c-compiler:local .
      ;;
    *)
      allow_builds=0
      ;;
  esac
fi

printf 'Sharing is on only while this worker is running. Press Ctrl+C to stop.\n'
printf 'Use Pause or Resume Sharing.command to change availability.\n'
if [ "$allow_builds" -eq 1 ]; then
  exec "$python" compute_api.py work --credentials "$credentials" --max-load 0.5 --allow-c-build
fi
exec "$python" compute_api.py work --credentials "$credentials" --max-load 0.5
