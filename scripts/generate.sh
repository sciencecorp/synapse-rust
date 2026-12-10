#!/bin/bash
# Regenerates src/api and src/api_version.rs from the synapse-api submodule.
# Needs only cargo: the protos are compiled in-process, without protoc.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo run --quiet -p codegen
