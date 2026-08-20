#!/bin/sh
set -eu

: "${INFRAI_API_KEY:?set INFRAI_API_KEY before running the worker}"
exec cargo run --bin queue-worker
