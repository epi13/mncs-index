#!/usr/bin/env bash
# Build a fixed Linux application launcher. Use a private installation directory.
set -euo pipefail
if (( $# != 4 && $# != 5 )); then
    echo 'usage: build-leased-tree.sh COMPILER STDLIB_LIBRARY STAGED_LIBRARY OUTPUT [VM_REPO]' >&2
    exit 64
fi
app=$(realpath "$(dirname "$0")/../apps/mncs-index-native.json")
runner=$(realpath "$(command -v mncs-gen10)")
std=$(realpath "$2")
lib=$(realpath "$3")
for value in "$app" "$runner" "$std" "$lib"; do
    [[ "$value" =~ ^/[a-zA-Z0-9_./+-]+$ ]] || exit 64
done
[[ ! -e "$4" && ! -L "$4" ]] || exit 64
umask 077
extra=()
if (( $# == 5 )); then
    worker=$(realpath -m "$4.worker")
    vm=$(realpath "$5/src")
    parallel=$(realpath "$(dirname "$app")/parallel-build.json")
    digest=$(realpath "$(dirname "$app")/digest-worker.json")
    for value in "$worker" "$vm" "$parallel" "$digest"; do
        [[ "$value" =~ ^/[a-zA-Z0-9_./+-]+$ ]] || exit 64
    done
    [[ ! -e "$4.worker" && ! -L "$4.worker" ]] || exit 64
    clang -std=c11 -Wall -Wextra -Werror "-DMNCS_PROGRAM=\"$runner\"" \
        '-DMNCS_WORKER_PROFILE="page"' "-DMNCS_WORKER_APP=\"$digest\"" "-DMNCS_WORKER_LIB=\"$lib\"" \
        "-DMNCS_WORKER_STD=\"$std\"" "$1/tools/process_runtime/worker.c" -o "$worker"
    extra=(-DMNCS_WORKER_WIDTH "-DMNCS_PARALLEL_APP=\"$parallel\"" "-DMNCS_VM=\"$vm\"" "-DMNCS_WORKER=\"$worker\"")
fi
clang "${extra[@]}" -std=c11 -pthread -Wall -Wextra -Werror \
    "-DMNCS_APP=\"$app\"" "-DMNCS_RUNNER=\"$runner\"" \
    "-DMNCS_STD=\"$std\"" "-DMNCS_LIB=\"$lib\"" \
    '-DMNCS_READ_COMMANDS="query-all","query-path","query-symbol","query-kind","check"' \
    '-DMNCS_REFRESH_COMMANDS="build","build-inc","watch-step"' \
    "$1/tools/fs_runtime/tree.c" -o "$4"
