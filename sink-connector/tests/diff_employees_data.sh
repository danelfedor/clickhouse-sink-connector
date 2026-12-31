#!/usr/bin/env bash
exec "$(dirname "${BASH_SOURCE[0]}")/compare_tables.sh" employees employees departments dept_emp dept_manager employees salaries titles
