#!/usr/bin/env bash
# Build a fixed Linux application launcher. Use a private installation directory.
set -euo pipefail
if (( $# != 4 )); then
    echo 'usage: build-leased-tree.sh COMPILER STDLIB_LIBRARY STAGED_LIBRARY OUTPUT' >&2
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
clang -std=c11 -pthread -Wall -Wextra -Werror \
    "-DMNCS_APP=\"$app\"" "-DMNCS_RUNNER=\"$runner\"" \
    "-DMNCS_STD=\"$std\"" "-DMNCS_LIB=\"$lib\"" \
    '-DMNCS_READ_COMMANDS="query-all","query-path","query-symbol","query-kind","check"' \
    '-DMNCS_REFRESH_COMMANDS="build","build-inc","watch-step"' \
    "$1/tools/fs_runtime/tree.c" -o "$4"
