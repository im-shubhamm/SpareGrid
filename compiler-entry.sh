#!/bin/bash
set -eu
export LC_ALL=C
ulimit -f 4096
case "${1:-single}" in
    single)
        cat > /work/source.c
        sources=(/work/source.c)
        ;;
    project)
        mkdir /work/project
        tar -xf - -C /work/project --no-same-owner --no-same-permissions
        mapfile -d '' -t sources < <(find /work/project -type f -name '*.c' -print0 | sort -z)
        ;;
    *)
        exit 2
        ;;
esac
if ! gcc -std=c17 -O2 -I/work/project "${sources[@]}" -o /work/program > /work/diagnostics 2>&1; then
    head -c 1024 /work/diagnostics >&2
    exit 2
fi
cat /work/program
