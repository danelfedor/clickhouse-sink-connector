#!/usr/bin/env bash
exec "$(dirname "${BASH_SOURCE[0]}")/../../../sink-connector/tests/diff_datatypes_lightweight_data.sh" "$@"
