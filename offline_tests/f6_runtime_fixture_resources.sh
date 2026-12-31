#!/usr/bin/env bash
# Read-only resource admission for disposable runtime PG fixtures. No override.
f6_runtime_memory_ok() {
  LC_ALL=C awk '
    /^[[:space:]]*MemAvailable:/ {
      count++
      if ($0 !~ /^MemAvailable:[[:space:]]+[0-9]+[[:space:]]+kB$/ || NF != 3 || length($2) > 12) bad=1
      else value=$2+0
    }
    END {exit !(count == 1 && !bad && value >= 2097152)}
  '
}
