#!/usr/bin/env bash
set -euo pipefail

# FlowLog fixture runner: every fixture through both lowering paths, from
# one task queue.
#
#   compiler  compiler.sh: `flowlog-compiler` compiles `program.dl` to a
#             standalone binary, which reads CSVs and writes `output/<rel>`.
#   lib       lib.sh: a runner crate links `flowlog-build` +
#             `flowlog-runtime`; a synthesized `main.rs` loads the CSVs,
#             drives the engine, and writes the same files host-side.
#
# Both modes diff `output/` against `expected/`, and both must pass.
# `--profile` also compiles each compiler-mode binary with `-P` and checks
# its profile against the plan the compiler predicted.
# common.sh holds discovery, the scheduler, and the comparison; the runners
# in tests/oracle/ stay separate.
#
# Layout:
#   tests/fixtures/<test_name>/
#     program.dl     Datalog source (must use .output or .printsize directives)
#     data/          Optional CSV input facts
#     expected/      Expected output files (one per output relation),
#                    `warnings` for the warning lines a run prints, without
#                    which a warning fails the fixture, and `errors` for the
#                    error lines of a run that fails, without which a failed
#                    run fails the fixture
#     commands.txt   Transaction transcript; present iff the program declares
#                    an `append` or `mutable` input, which makes the fixture
#                    incremental
#     runtime_flags  Optional runtime flags, one token per line (e.g. -w 4
#                    for multi-worker); library mode takes only -w and
#                    --error-at-recursion-limit or --return-at-recursion-limit
#     compile_flags  Optional compiler flags (e.g. --str-intern)
#     udf.rs         Optional user-defined functions
#     include_dirs   Optional `-I` directories, one per line
#     main.rs        Optional library-mode main in place of the synthesized
#                    one, for a fixture of the library API itself (`lib_*`),
#                    which compiler mode skips
#
# Naming: an incremental fixture is `txn_*` (transaction shell mechanics),
# `mixed_*` (static and mutable inputs in one program), `append_*` (an
# append input), or `*_delta` (a batch feature re-checked per epoch). Static
# fixtures use none of these. The runner refuses a fixture whose name,
# `commands.txt`, and `.decl`s disagree.

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
source "$(dirname "${BASH_SOURCE[0]}")/compiler.sh"
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<EOF
Usage:
  $(basename "$0") [-m MODE] [-j N] [--shard I/N] [--profile] [--optimize-layouts]
      [test_name ...]

Run the FlowLog fixtures under tests/fixtures/<name>/ through the compiler
and library lowering paths, and diff their outputs against expected/.
Incremental fixtures (those with an \`append\` or \`mutable\` input and a
commands.txt transcript) are named txn_*, mixed_*, append_*, or *_delta.

Options:
  -m MODE         compiler, lib, or both (default both).
  -j N            Run up to N tasks in parallel (default 1). Each worker
                  keeps its own Cargo caches under target/e2e/slot-N, so the
                  runtime builds once per worker and mode, not once per fixture.
  --shard I/N     Run only shard I of N (the fixtures split into N groups).
  --profile       Compiler mode only: compile with -P, and fail a fixture
                  whose profile does not match its plan (flowlog-visualizer
                  reads it back).
  --optimize-layouts
                  Compile every fixture with layout optimization on. Rows
                  then arrive in another order, so only an output that
                  declares order_by is compared in order.

Examples:
  $(basename "$0")                     # everything, one task at a time
  $(basename "$0") -j 8                # 8 workers
  $(basename "$0") -m lib agg_sum      # one fixture, library mode only
  $(basename "$0") --shard 1/8         # first of 8 shards, both modes
  $(basename "$0") -m compiler --profile -j 8   # profiler drift check
  $(basename "$0") --optimize-layouts -j 8      # with optimized layouts
EOF
}

###############################################################################
# Entry point
###############################################################################

# One task, inside a worker. Each mode builds into its own Cargo target
# directory within the slot: the generated crates' rustflags differ from the
# runner crate's, so the two cannot share artifacts.
run_task() {
    local mode="$1" test_dir="$2"
    export CARGO_TARGET_DIR="${SLOT_DIR}/${mode}/cargo"

    local detail
    if ! detail=$(check_fixture_layout "$test_dir"); then
        fail_task "fixture layout" "$detail"
        return
    fi
    case "$mode" in
        compiler) run_compiler_task "$test_dir" ;;
        lib) run_lib_task "$test_dir" ;;
    esac
}

main() {
    parse_args "$@"
    apply_shard

    local -a modes=()
    [[ "$PARSED_MODE" == lib ]] || modes+=(compiler)
    [[ "$PARSED_MODE" == compiler ]] || modes+=(lib)

    echo ""
    echo -e "  ${BOLD}FlowLog Fixture Tests${NC}"
    echo ""

    # The named fixtures, or all of them.
    local -a dirs=()
    local name
    if (( ${#PARSED_POSITIONAL[@]} > 0 )); then
        for name in "${PARSED_POSITIONAL[@]}"; do
            [[ -f "${TESTS_DIR}/${name}/program.dl" ]] || die "Test not found: $name"
            dirs+=("${TESTS_DIR}/${name}")
        done
    else
        mapfile -t dirs < <(all_test_dirs)
    fi

    # SQLite fixtures need the compiler's I/O; library engines read text
    # files. A fixture with its own main.rs tests the library API, which a
    # compiled binary does not have.
    local -a tasks=()
    local test_dir mode
    for test_dir in "${dirs[@]}"; do
        for mode in "${modes[@]}"; do
            [[ "$mode" == lib && -f "$test_dir/sqlite_setup.sql" ]] && continue
            [[ "$mode" == compiler && -f "$test_dir/main.rs" ]] && continue
            tasks+=("${mode}|${test_dir}")
        done
    done
    (( ${#tasks[@]} > 0 )) || { echo -e "  ${DIM}No tests to run.${NC}"; return 0; }

    local jobs="$PARSED_JOBS"
    (( jobs > ${#tasks[@]} )) && jobs=${#tasks[@]}

    if [[ "$PARSED_MODE" != lib ]]; then
        build_compiler_tools
    fi
    echo -e "  ${DIM}Running ${#tasks[@]} tests (${modes[*]}, -j ${jobs})...${NC}"
    echo ""
    run_tasks "$jobs" "${tasks[@]}"

    echo ""
    print_summary "${tasks[@]}"
}

main "$@"
