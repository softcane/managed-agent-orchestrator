#!/bin/sh
set -eu
test "$(cat BRIEF.md)" = "$(printf 'Sweden = 120\nGermany = 185\nDifference = 65\n')"
printf 'fixture comparison passed\n'
