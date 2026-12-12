#!/usr/bin/env bash
#
# Helpers used by the library-mode runner synthesizer:
#   - tests/lib/runner_synth.sh         (fixture + oracle test runners)
#
# Used to be shared with tools/benchmark/lib_runner.sh as well; that
# script left this repo with the perf split (see ../../AGENTS.md). The
# helpers below are kept as standalone utilities because the perf-side
# synthesizer in flowlog-bench will want the same primitives — and
# because `runner_synth.sh` itself benefits from the separation.
#
# Read `.input` and `.output` directive parameters, and map FlowLog data
# types to Rust types. Pure stateless functions: no globals, no side
# effects.

[[ -n "${FLOWLOG_LIB_SYNTH_COMMON_LOADED:-}" ]] && return 0
FLOWLOG_LIB_SYNTH_COMMON_LOADED=1

###############################################################################
# .dl parsing — single-file reads (caller walks `.include` chains if needed)
###############################################################################

# Echo the filename when the relation is declared with `IO="file"`; exit 1
# (empty stdout) otherwise. Callers use it to decide whether to emit a
# preload epoch for that EDB.
file_backed_filename() {
    local dl_file="$1" rel="$2"
    local line fname
    line=$(grep -iE "^[[:space:]]*\.input[[:space:]]+${rel}([[:space:]]|\\()" "$dl_file" 2>/dev/null | head -1 || true)
    [[ -n "$line" ]] || return 1
    echo "$line" | grep -qE 'IO[[:space:]]*=[[:space:]]*"file"' || return 1
    fname=$(echo "$line" | grep -oE 'filename[[:space:]]*=[[:space:]]*"[^"]+"' | sed -E 's/.*"([^"]+)"/\1/')
    [[ -n "$fname" ]] || fname="${rel}.csv"
    echo "$fname"
}

# Echo the value of `<param>="…"` from a `.<directive> <rel>(…)` line.
# Empty stdout (and non-zero status) when the directive line or param is
# missing. Used by `output_delimiter_for` below.
_extract_directive_param() {
    local dl_file="$1" directive="$2" rel="$3" param="$4"
    local line
    line=$(grep -iE "^[[:space:]]*\.${directive}[[:space:]]+${rel}([[:space:]]|\\()" "$dl_file" 2>/dev/null | head -1 || true)
    [[ -n "$line" ]] || return 1
    local val
    val=$(echo "$line" | grep -oE "${param}[[:space:]]*=[[:space:]]*\"[^\"]*\"" | sed -E 's/.*"([^"]*)"/\1/')
    [[ -n "$val" ]] || return 1
    echo "$val"
}

# Echo the raw delimiter declared by `.output <Rel>(delimiter="...", ...)`.
# The returned string is the source form, so escape sequences (`\t`, `\n`,
# `\r`, `\\`, `\0`) are intact. Rust's char/str escape syntax matches our
# `.dl` convention, so callers emitting Rust source can splice the value
# into a literal verbatim. Defaults to TAB (`\t`) when no delimiter is set,
# matching the compiler's Soufflé-compat output convention
# (`<RawName>.csv`, TAB-separated).
output_delimiter_for() {
    local dl_file="$1" rel="$2"
    _extract_directive_param "$dl_file" "output" "$rel" "delimiter" 2>/dev/null \
        || printf '%s' '\t'
}

###############################################################################
# Type codegen
###############################################################################

# Map a FlowLog `.decl` data type to its Rust equivalent. Aliases mirror
# `flowlog-build/src/parser/grammar.pest`:
#   number  → int32   unsigned → uint32
#   float   → f32     symbol   → string
dl_to_rust_type() {
    case "$1" in
        int8)                       echo "i8" ;;
        int16)                      echo "i16" ;;
        int32 | signed | number)    echo "i32" ;;
        int64)                      echo "i64" ;;
        uint8)                      echo "u8" ;;
        uint16)                     echo "u16" ;;
        uint32 | unsigned)          echo "u32" ;;
        uint64)                     echo "u64" ;;
        float32 | float)            echo "f32" ;;
        float64 | f64)              echo "f64" ;;
        string | symbol)            echo "String" ;;
        bool)                       echo "bool" ;;
        *)                          echo "$1" ;;
    esac
}
