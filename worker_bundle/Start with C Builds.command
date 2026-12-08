#!/bin/bash
set -eu
cd "$(dirname "$0")"
exec /bin/bash 'Start SpareGrid.command' --with-c-builds
