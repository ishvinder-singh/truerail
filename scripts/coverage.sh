#!/bin/sh
# Fails if the tests cover too few statements. Usage: coverage.sh <profile>
set -eu
awk '
    NR == 1 || $1 ~ /\/internal\/(dbgen|testkit)\/|\.gen\.go:/ { next }
    { size[$1] = $2; if ($3 > 0) hit[$1] = 1 }
    END {
        minimum["payment"] = 95; minimum["ledger"] = 95
        for (block in size) {
            split(block, path, "/internal/"); split(path[2], part, "/")
            name = part[1]
            total[name] += size[block]; all += size[block]
            if (block in hit) { covered[name] += size[block]; done += size[block] }
        }
        for (name in total) {
            percent = 100 * covered[name] / total[name]
            low = (name in minimum) && percent < minimum[name]
            printf "%-12s %5.1f%%%s\n", name, percent, (low ? "  below " minimum[name] "%" : "") | "sort"
            failed = failed || low
        }
        close("sort")
        percent = 100 * done / all
        printf "%-12s %5.1f%%%s\n", "all", percent, (percent < 90 ? "  below 90%" : "")
        exit (failed || percent < 90)
    }' "$1"
