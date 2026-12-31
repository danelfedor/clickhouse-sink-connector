#!/usr/bin/env bash
exec "$(dirname "${BASH_SOURCE[0]}")/compare_tables.sh" sakila sakila actor address category city country customer film film_actor film_category film_text inventory language payment rental staff store
