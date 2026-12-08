#!/bin/bash
set -eu
umask 077
state="$HOME/Library/Application Support/SpareGrid"
mkdir -p "$state"
pause="$state/worker.paused"

if [ -f "$pause" ]; then
  rm "$pause"
  printf 'Sharing resumed. The worker must be running to accept jobs.\n'
else
  touch "$pause"
  printf 'Sharing paused. The current job, if any, can finish.\n'
fi
