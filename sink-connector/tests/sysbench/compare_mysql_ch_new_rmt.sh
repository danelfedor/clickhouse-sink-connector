#!/usr/bin/env bash
export NEW_RMT=true
exec "$(dirname "${BASH_SOURCE[0]}")/compare_mysql_ch.sh" "$@"
