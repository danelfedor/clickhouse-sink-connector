#!/usr/bin/env bash
# Prefer the caller's environment. Otherwise use a per-user toolchain if installed.
tools="${XDG_DATA_HOME:-$HOME/.local/share}/clickhouse-sink-connector"
if [[ -z ${JAVA_HOME:-} && -x "$tools/jdk-21/bin/java" ]]; then
    export JAVA_HOME="$tools/jdk-21"
fi
if [[ -n ${JAVA_HOME:-} ]]; then export PATH="$JAVA_HOME/bin:$PATH"; fi
if ! command -v go >/dev/null && [[ -x "$tools/go/bin/go" ]]; then
    export GOROOT="$tools/go" PATH="$tools/go/bin:$PATH"
fi
