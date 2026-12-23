#!/usr/bin/env bash
# Runs all tests, also those in virtual machines. `nix flake check` would do the
# same, but it prepares all of them at once, which needs more than 11 GB of memory.
set -euo pipefail
cd "$(dirname "$0")/.."
checks=.#checks.x86_64-linux
tests=()
for name in $(nix eval --raw "$checks" --apply 'c: toString (builtins.attrNames c)'); do
  tests+=("$(nix eval --raw "$checks.$name.drvPath")^*")
done
nix build --no-link -L -j 4 "${tests[@]}"
echo "All ${#tests[@]} tests passed."
