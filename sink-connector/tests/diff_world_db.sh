#!/usr/bin/env bash
exec "$(dirname "${BASH_SOURCE[0]}")/compare_tables.sh" "${1:-world}" "${1:-world}" city country countrylanguage
