#!/usr/bin/env bash
#
# Compiler mode for `run.sh`: `flowlog-compiler` compiles `program.dl` to a
# standalone binary, which reads the fixture's CSVs and writes
# `output/<rel>` files. With `--profile`, the binary is compiled with `-P`
# and its profile is read back against the plan. Defines
# `run_compiler_task <fixture_dir>` and `build_compiler_tools`.
# Sourced by run.sh; not executable on its own.

source "$(dirname "${BASH_SOURCE[0]}")/sqlite_helper.sh"

readonly COMPILER_BIN="${TARGET_DIR}/release/flowlog-compiler"
readonly VISUALIZER_BIN="${TARGET_DIR}/release/flowlog-visualizer"

# A direct path dependency keeps runtime version bumps testable before release.
export FLOWLOG_RUNTIME_PATH="${ROOT_DIR}/flowlog-runtime"

build_compiler_tools() {
    local -a packages=(-p flowlog-compiler)
    if (( PARSED_PROFILE )); then
        packages+=(-p flowlog-visualizer)
    fi

    echo -e "  ${YELLOW}Building compiler tools (release)...${NC}"
    (cd "$ROOT_DIR" && cargo build --release --quiet "${packages[@]}")
    [[ -x "$COMPILER_BIN" ]] || die "Compiler binary not found: $COMPILER_BIN"
    if (( PARSED_PROFILE )); then
        [[ -x "$VISUALIZER_BIN" ]] || die "Visualizer binary not found: $VISUALIZER_BIN"
    fi
}

# Flags for `flowlog-compiler`, from the fixture's optional `udf.rs`,
# `compile_flags` (whitespace-split, `#` comments), and `include_dirs`
# (paths relative to the fixture, one per line).
compile_flags_for() {
    local test_dir="$1"
    [[ -f "$test_dir/udf.rs" ]] && printf '%s\n' --udf-file "$test_dir/udf.rs"
    fixture_compile_flags "$test_dir"
    if [[ -f "$test_dir/include_dirs" ]]; then
        local line
        while IFS= read -r line || [[ -n "$line" ]]; do
            [[ -n "$line" ]] && printf '%s\n' -I "$test_dir/$line"
        done < "$test_dir/include_dirs"
    fi
}

run_compiler_task() {
    local test_dir="$1"

    # The slot's scratch directory holds one fixture at a time: the binary,
    # its inputs, `output/`, and the logs. It is left in place after the
    # task, so a failure can be inspected.
    local work_dir="${SLOT_DIR}/compiler/work"
    local output_dir="${work_dir}/output"
    local compile_log="${work_dir}/compile.log"
    local run_log="${work_dir}/run.log"
    local stderr_log="${work_dir}/stderr.log"
    rm -rf "$work_dir"
    mkdir -p "$output_dir"

    # 1) Compile
    local -a compile_flags=()
    mapfile -t compile_flags < <(compile_flags_for "$test_dir")
    if (( PARSED_PROFILE )); then
        compile_flags+=(-P)
    fi
    # A fixture can ask for it itself, and the compiler takes it once.
    if (( PARSED_OPTIMIZE_LAYOUTS )) && [[ " ${compile_flags[*]} " != *" --optimize-layouts "* ]]; then
        compile_flags+=(--optimize-layouts)
    fi
    if ! "$COMPILER_BIN" -D output "${compile_flags[@]}" "$test_dir/program.dl" \
            -o "$work_dir/program" >"$compile_log" 2>&1; then
        fail_task "compilation failed" "$(log_tail "$compile_log")"
        return
    fi

    # 2) Stage inputs
    if compgen -G "$test_dir/data/*" > /dev/null; then
        cp "$test_dir"/data/* "$work_dir/"
    fi
    local sqlite=0
    if [[ -f "$test_dir/sqlite_setup.sql" ]]; then
        sqlite=1
        if ! setup_sqlite_fixture "$test_dir" "$work_dir" >"$run_log" 2>&1; then
            fail_task "SQLite setup failed" "$(log_tail "$run_log")"
            return
        fi
    fi

    # 3) Execute; an incremental fixture reads its transcript on stdin.
    local -a runtime_flags=()
    [[ -f "$test_dir/runtime_flags" ]] && mapfile -t runtime_flags < "$test_dir/runtime_flags"
    local stdin=/dev/null
    [[ -f "$test_dir/commands.txt" ]] && stdin="$test_dir/commands.txt"
    local status=0
    (cd "$work_dir" && ./program "${runtime_flags[@]}" <"$stdin" >"$run_log" 2>"$stderr_log") \
        || status=$?
    if ! accept_run_status "$test_dir" "$status" "$stderr_log" "$output_dir"; then
        fail_task "execution failed" "$(log_tail "$stderr_log")"
        return
    fi

    # Where rustyline cannot drive the terminal, as with TERM=dumb, the
    # incremental shell prompts on stdout, and a command it refuses reports
    # on stderr alone, so prompts can run together before a size line.
    # Strip them all so batch and incremental sizes use the same
    # expectations. A warning, from a loop that returned at its recursion
    # limit, goes to stderr, which holds no prompt.
    local sizes warnings
    if sizes=$(sed 's/^\(\[t=[0-9][0-9]*\] >> \)*//' "$run_log" | grep '^\[size\]'); then
        printf '%s\n' "$sizes" > "${output_dir}/printsize"
    fi
    if warnings=$(grep '^warning: ' "$stderr_log"); then
        printf '%s\n' "$warnings" > "${output_dir}/warnings"
    fi
    if (( sqlite )) && ! export_sqlite_outputs "$test_dir" "$work_dir" >>"$run_log" 2>&1; then
        fail_task "SQLite query failed" "$(log_tail "$run_log")"
        return
    fi

    # 4) Compare. SQLite rows and multi-worker output have no pinned order.
    local use_sort=$sqlite detail
    [[ -f "$test_dir/runtime_flags" ]] && grep -q -- '-w' "$test_dir/runtime_flags" && use_sort=1
    if ! detail=$(compare_expected_outputs "$test_dir" "$output_dir" "$use_sort"); then
        fail_task "output mismatch" "$detail"
        return
    fi

    # 5) Profile. The plan predicts every operator address the run logs;
    # a plan that drifted from the binary would misattribute metrics.
    if (( PARSED_PROFILE )); then
        local log_dir="${work_dir}/program_log" profile_log="${work_dir}/profile.log"
        if ! "$VISUALIZER_BIN" --ops "$log_dir/ops.json" --metrics "$log_dir/metrics" \
                --out "$work_dir/profile.html" >"$profile_log" 2>&1; then
            fail_task "profile check failed" "$(log_tail "$profile_log")"
            return
        fi
    fi
    pass_task
}
