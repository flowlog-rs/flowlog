#!/usr/bin/env bash
#
# Lib-mode runner crate synthesis; shared between fixture (L1) and oracle
# (L2) test runners. The library API has no file I/O, so each test driver
# synthesizes a small Rust crate that uses `flowlog-build` to compile the
# .dl into a typed engine, parses CSVs, drives the engine, and writes
# outputs.
#
# Caller contract:
#
#   # Required: path to the (persistent) runner crate directory.
#   LIB_RUNNER_DIR="${ROOT_DIR}/target/e2e/slot-0/lib/crate"
#
#   # Optional Builder knobs; unset = default (off). Set to 1 to enable.
#   LIB_RUNNER_STR_INTERN=1
#
#   # Optional `recursion_limit` attribute of the synthesized main.rs, which
#   # a library user writes in their crate for a program of many algebraic
#   # data types (flowlog-build, "Many algebraic data types"); unset =
#   # rustc's default, 128.
#   LIB_RUNNER_RUSTC_RECURSION_LIMIT=288
#
#   source "${ROOT_DIR}/tests/lib/runner_synth.sh"
#
#   ensure_runner_crate
#   write_build_rs "$test_dir"
#   write_main_rs  "$test_dir/program.dl"
#   (cd "$LIB_RUNNER_DIR" && cargo run --release)
#
# Runtime: the synthesized `main.rs` reads `WORKERS` (unset -> 1) and
# `RECURSION_LIMIT` (`error:N` or `return:N`; unset -> the default) from
# the environment, and writes each warning of a loop that returned at its
# recursion limit to `output/warnings`, as the binary prints it.

[[ -n "${FLOWLOG_LIB_RUNNER_SYNTH_SH_LOADED:-}" ]] && return 0
FLOWLOG_LIB_RUNNER_SYNTH_SH_LOADED=1

source "$(dirname "${BASH_SOURCE[0]}")/shared.sh"
source "$(dirname "${BASH_SOURCE[0]}")/synth_common.sh"

###############################################################################
# .dl parsing helpers
###############################################################################

# Glob for all .dl files reachable from a fixture (program.dl + any
# .dl files in sibling directories that .include resolves into). The
# parser walks .include chains itself, but our grep needs to see them all.
all_dl_files() {
    local dl_file="$1"
    echo "$dl_file"
    local dir
    dir="$(dirname "$dl_file")"
    find "$dir" -name '*.dl' ! -path "$dl_file" 2>/dev/null
}

# Extract input relation names (one per line, lowercase) from a .dl file
# and any sibling included .dl files. Anchored to line-start (modulo
# whitespace) so `// .input Foo` comments are skipped. The `.` in the
# name pattern admits component-instance relations like `a.P`; on output
# the dot is rewritten to `·` (U+00B7) to mirror the inliner's rename
# in `flowlog-build/src/parser/program.rs::normalize_inliner_dots`.
parse_input_relations() {
    local dl_file="$1"
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        (grep -oE '^[[:space:]]*\.input[[:space:]]+[A-Za-z_][A-Za-z0-9_.]*' "$f" 2>/dev/null || true) \
            | awk '{ name = tolower($2); gsub(/\./, "·", name); print name }'
    done < <(all_dl_files "$dl_file") \
        | sort -u
}

# Resolve the data filename for `.input <rel>` across the .dl + every
# sibling include file. Wraps [`input_filename_for`] from `tests/lib/shared.sh`
# with the include-walk; falls back to `<rel>.csv` if no .input is found.
parse_input_filename() {
    local dl_file="$1" rel="$2"
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        if grep -qiE "^[[:space:]]*\.input[[:space:]]+${rel}([[:space:]]|\\()" "$f" 2>/dev/null; then
            input_filename_for "$f" "$rel"
            return 0
        fi
    done < <(all_dl_files "$dl_file")
    echo "${rel}.csv"
}

# Extract `.output` relation names (lowercase, one per line) from a .dl file
# and any sibling included .dl files. `.printsize` is deliberately not one of
# them: it surfaces as a `<rel>_size` count on the results struct, with no
# rows field for a writer to read, so a relation carrying only `.printsize`
# gets no writer at all. Anchored to line-start
# (modulo whitespace) so commented directives are skipped. The `.` in the
# name pattern admits component-instance relations like `a.P`; on output
# the dot is rewritten to `·` (U+00B7) to mirror the inliner's rename
# in `flowlog-build/src/parser/program.rs::normalize_inliner_dots`.
parse_output_relations() {
    local dl_file="$1"
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        (grep -oE '^[[:space:]]*\.output[[:space:]]+[A-Za-z_][A-Za-z0-9_.]*' "$f" 2>/dev/null || true) \
            | awk '{ name = tolower($2); gsub(/\./, "·", name); print name }'
    done < <(all_dl_files "$dl_file") \
        | sort -u
}

# Map a lowered output-relation name (as produced by `parse_output_relations`,
# e.g. `reach`, `a·p`) back to its on-disk output filename in the new
# Souffle-compat shape: the case-preserved `.output`/`.printsize` token with
# literal dots, plus a `.csv` extension (e.g. `Reach.csv`, `a.P.csv`). Mirrors
# the compiler's `<RawName>.csv` convention so lib-mode output matches the
# `expected/` files. Falls back to `<lower>.csv` if no directive is found.
output_filename_for() {
    local dl_file="$1" want_lower="$2"
    local f raw rawlower
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        while IFS= read -r raw; do
            [[ -n "$raw" ]] || continue
            # Lowercase + dot->· to match parse_output_relations' awk form.
            rawlower="${raw,,}"; rawlower="${rawlower//./·}"
            if [[ "$rawlower" == "$want_lower" ]]; then
                printf '%s.csv' "$raw"
                return 0
            fi
        done < <(grep -oE '^[[:space:]]*\.(output|printsize)[[:space:]]+[A-Za-z_][A-Za-z0-9_.]*' "$f" 2>/dev/null | awk '{print $2}')
    done < <(all_dl_files "$dl_file")
    printf '%s.csv' "$want_lower"
}

# Lookup a `.decl <Name>(field1: type1, field2: type2, ...)` declaration
# across the .dl file and any sibling included files. Echoes a
# space-separated list of field names. Returns 1 if not found.
parse_decl_fields() {
    local dl_file="$1"
    local rel="$2"
    _parse_decl "$dl_file" "$rel" name
}

# Like parse_decl_fields but echoes `name:dltype` pairs.
parse_decl_typed_fields() {
    local dl_file="$1"
    local rel="$2"
    _parse_decl "$dl_file" "$rel" both
}

_parse_decl() {
    local dl_file="$1"
    local rel="$2"
    local mode="$3"
    # Names that went through the dot->· rename refer to component-instance
    # relations (`a.P` from `.init a = Pair<...>`). The user `.decl` lives
    # inside the `.comp` body under its bare suffix (`P`), so fall back to
    # matching the post-`·` tail when the full name has no direct decl.
    local search_names=("$rel")
    if [[ "$rel" == *·* ]]; then
        search_names+=("${rel##*·}")
    fi
    local line=""
    local name
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        for name in "${search_names[@]}"; do
            line=$(grep -iE "^[[:space:]]*\.decl[[:space:]]+${name}[[:space:]]*\(" "$f" 2>/dev/null | head -1 || true)
            [[ -n "$line" ]] && break 2
        done
    done < <(all_dl_files "$dl_file")
    [[ -n "$line" ]] || return 1
    local inside
    inside=$(echo "$line" | sed -E 's/^[^(]*\(([^)]*)\).*$/\1/')
    [[ -n "$inside" ]] || { echo ""; return 0; }  # nullary
    # Attribute names are lowercased to mirror parser normalization
    # (flowlog-build/src/parser/declaration/attribute.rs). The
    # generated struct exposes lowercase field names; loaders / writers
    # must match.
    if [[ "$mode" == "both" ]]; then
        echo "$inside" \
            | tr ',' '\n' \
            | awk -F: '{
                name = $1; ty = $2
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", name)
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", ty)
                # A semilattice column, `d: min<int32>` or `c: join<Val>`, holds
                # its wrapped type.
                if (ty ~ /^[A-Za-z_][A-Za-z0-9_]*[[:space:]]*<.*>$/) {
                    sub(/^[^<]*<[[:space:]]*/, "", ty)
                    sub(/[[:space:]]*>$/, "", ty)
                }
                print tolower(name) ":" ty
              }' \
            | tr '\n' ' '
    else
        echo "$inside" \
            | tr ',' '\n' \
            | awk -F: '{
                name = $1
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", name)
                print tolower(name)
              }' \
            | tr '\n' ' '
    fi
}

# The `.type` declarations of a `.dl` file, each on one line however the
# source breaks it. Nothing closes a declaration's right side, so it runs on
# up to its `=` or `<:`, while a `(` or `{` is open, while it ends in `=`,
# `|` or `,`, and onto a next line that begins with `|` or `{`. A comment,
# `//` or `#`, is dropped first: a bracket inside one is no bracket.
type_decls() {
    awk '
        function open_brackets(s,    t, opened) {
            t = s; opened = gsub(/[({]/, "", t)
            t = s; return opened - gsub(/[)}]/, "", t)
        }
        { sub(/(\/\/|#).*$/, "") }
        decl != "" && /^[[:space:]]*$/ { next }
        decl != "" && (decl !~ /=|<:/ || open_brackets(decl) > 0 ||
                       decl ~ /[=|,][[:space:]]*$/ || /^[[:space:]]*[|{]/) {
            decl = decl " " $0; next
        }
        decl != "" { print decl; decl = "" }
        /^[[:space:]]*\.type([[:space:]]|$)/ { decl = $0 }
        END { if (decl != "") print decl }
    ' "$1"
}

# If `typename` names a tuple `.type` (`.type T = ( a: U, b: V )`), echo its
# field type sources space-separated (`U V`) and return 0. Otherwise return 1.
# A bare `=` alias (`.type T = Other`) is followed transitively; a `<:` subtype
# erases to a primitive, so it is not a tuple here.
#
# `seen` holds, in lower case and space-separated, the names already on the
# way to `typename`: each alias followed and each tuple entered. A name among
# them is not a tuple here, which ends a search that would go round. No
# alias or tuple of a valid program leads back to itself, but one can here:
# the search takes the first `.type` of a name, in whichever component, so
# a name may lead it to a declaration of another scope. The answer for such
# a program can be wrong; the search still ends.
tuple_field_types() {
    local dl_file="$1"
    local typename="$2"
    local seen="${3:-}"
    [[ " $seen " == *" ${typename,,} "* ]] && return 1
    local f line inside
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        # Component-prefixed names (`a·Pair`) declare the bare type inside the
        # `.comp` body, so match on the post-`·` tail too.
        local search="${typename##*·}"
        # A `.`, the one pattern character a name can hold, stands for
        # itself: unescaped, `cfg.Town` would name a `.type cfg_Town`.
        line=$(type_decls "$f" | grep -iE "^[[:space:]]*\.type[[:space:]]+${search//./\\.}[[:space:]]*=" 2>/dev/null | head -1 || true)
        [[ -n "$line" ]] || continue
        if [[ "$line" == *'('* ]]; then
            inside=$(echo "$line" | sed -E 's/^[^(]*\(([^)]*)\).*$/\1/')
            echo "$inside" \
                | tr ',' '\n' \
                | awk -F: '{ ty=$2; gsub(/^[[:space:]]+|[[:space:]]+$/, "", ty); print ty }' \
                | tr '\n' ' '
            return 0
        fi
        # Bare alias RHS; follow it.
        local rhs
        rhs=$(echo "$line" | sed -E 's/^[^=]*=[[:space:]]*//; s/[[:space:]]+$//')
        # Only one name is an alias. Any other right side would be searched
        # for as a pattern, and one with a `|` in it (an algebraic data
        # type's variants, a union's members) can find this same line.
        [[ "$rhs" =~ ^[A-Za-z0-9_.]+$ ]] || return 1
        tuple_field_types "$dl_file" "$rhs" "$seen ${typename,,}"
        return $?
    done < <(all_dl_files "$dl_file")
    return 1
}

# If `typename` names an algebraic data type (`.type T = A {} | B {}`), echo
# its name as declared, which the engine's enum `adt::T` takes, and return 0.
# Otherwise return 1. As in `tuple_field_types`, the name matches in any case,
# a bare `=` alias (`.type U = T`) is followed transitively, and a name among
# `seen` ends the search.
adt_type_name() {
    local dl_file="$1"
    local typename="$2"
    local seen="${3:-}"
    [[ " $seen " == *" ${typename,,} "* ]] && return 1
    local f line
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        line=$(type_decls "$f" | grep -iE "^[[:space:]]*\.type[[:space:]]+${typename//./\\.}[[:space:]]*=" 2>/dev/null | head -1 || true)
        [[ -n "$line" ]] || continue
        if [[ "$line" == *'{'* ]]; then
            echo "$line" | sed -E 's/^[[:space:]]*\.type[[:space:]]+([^[:space:]=]+).*$/\1/'
            return 0
        fi
        [[ "$line" == *'('* ]] && return 1
        # Bare alias RHS; follow it.
        local rhs
        rhs=$(echo "$line" | sed -E 's/^[^=]*=[[:space:]]*//; s/[[:space:]]+$//')
        # Only one name is an alias, as in `tuple_field_types`.
        [[ "$rhs" =~ ^[A-Za-z0-9_.]+$ ]] || return 1
        adt_type_name "$dl_file" "$rhs" "$seen ${typename,,}"
        return $?
    done < <(all_dl_files "$dl_file")
    return 1
}

# Rust expression that formats the value at `access` (a place expr like `r.0`)
# for output. A primitive column is its bare `Display`; a tuple column resolves
# to the FlowLog tuple form `(a, b)` (comma-space separated, recursing into
# nested tuples) so lib-mode output matches the binary-mode serializer.
# `seen`, as `tuple_field_types` takes it, names the tuples this value lies in.
fmt_col_expr() {
    local dl_file="$1"
    local access="$2"
    local dltype="$3"
    local seen="${4:-}"
    local field_types
    if field_types=$(tuple_field_types "$dl_file" "$dltype" "$seen") && [[ -n "$field_types" ]]; then
        local inner_fmt="" inner_args="" j=0 first=1 ft sub
        for ft in $field_types; do
            sub=$(fmt_col_expr "$dl_file" "${access}.${j}" "$ft" "$seen ${dltype,,}")
            if (( first )); then
                inner_fmt="{}"; inner_args="$sub"; first=0
            else
                inner_fmt+=", {}"; inner_args+=", $sub"
            fi
            j=$((j + 1))
        done
        # A 1-tuple needs the trailing comma; `(e0,)`; matching the source
        # grammar and the binary serializer.
        (( j == 1 )) && inner_fmt+=","
        printf 'format!("(%s)", %s)' "$inner_fmt" "$inner_args"
    else
        printf '%s' "$access"
    fi
}

# Rust type of a row of `arity` columns spelled `tys`: a tuple up to 12
# columns, with the 1-tuple trailing comma, and flowlog-runtime's `RowN`
# past that, as flowlog-codegen lowers it.
_row_ty() {
    local arity="$1" tys="$2"
    if (( arity > 12 )); then
        printf '::flowlog_runtime::row::Row%s<%s>' "$arity" "$tys"
    elif (( arity == 1 )); then
        printf '(%s,)' "$tys"
    else
        printf '(%s)' "$tys"
    fi
}

# Path that goes before the parenthesized fields of a row value of `arity`
# columns: none for a tuple, `RowN` past 12 columns.
_row_ctor() {
    local arity="$1"
    if (( arity > 12 )); then
        printf '::flowlog_runtime::row::Row%s' "$arity"
    fi
}

# Rust type for a column's declared `dltype`, resolving `.type` tuple aliases to
# the nested Rust tuple they lower to (e.g. `P = (a:int32, b:int32)` -> `(i32,
# i32)`), recursing for nesting and emitting the 1-tuple trailing comma.
# An algebraic data type is its enum in the engine's `adt` module. Primitives
# fall back to `dl_to_rust_type`. `seen`, as `tuple_field_types` takes it,
# names the tuples this type lies in.
dl_to_rust_type_deep() {
    local dl_file="$1" dltype="$2" seen="${3:-}"
    local field_types adt_name
    if field_types=$(tuple_field_types "$dl_file" "$dltype" "$seen") && [[ -n "$field_types" ]]; then
        local tys="" first=1 ft sub n=0
        for ft in $field_types; do
            sub=$(dl_to_rust_type_deep "$dl_file" "$ft" "$seen ${dltype,,}")
            if (( first )); then tys="$sub"; first=0; else tys+=", $sub"; fi
            n=$((n + 1))
        done
        _row_ty "$n" "$tys"
    elif adt_name=$(adt_type_name "$dl_file" "$dltype"); then
        printf 'prog::adt::%s' "$adt_name"
    else
        dl_to_rust_type "$dltype"
    fi
}

# Rust expression that parses `cell` (an expr for an untrimmed `&str`, like
# `cols[0]`) as an input column declared `dltype`, by the binary's white
# space rules: a string is the cell as written, and any other value ignores
# surrounding white space. A value of an algebraic data type is read as
# output writes it. Under `--str-intern` a string inside such a value is
# interned here, as the row is staged, and a string column when the engine
# loads the row: `ord` numbers a fixture that reads both in another order
# than the binary does.
parse_col_expr() {
    local dl_file="$1"
    local cell="$2"
    local dltype="$3"
    local rust_ty
    rust_ty=$(dl_to_rust_type_deep "$dl_file" "$dltype")
    if [[ "$rust_ty" == "String" ]]; then
        printf '%s.to_string()' "$cell"
    elif [[ "$rust_ty" == prog::adt::* ]]; then
        printf '<%s as ::flowlog_runtime::adt::Adt>::from_text(%s.trim()).expect("bad col")' \
            "$rust_ty" "$cell"
    else
        printf '%s.trim().parse::<%s>().expect("bad col")' "$cell" "$rust_ty"
    fi
}

###############################################################################
# Runner crate management
###############################################################################

ensure_runner_crate() {
    [[ -n "${LIB_RUNNER_DIR:-}" ]] || die "ensure_runner_crate: LIB_RUNNER_DIR not set"
    mkdir -p "$LIB_RUNNER_DIR/src" "$LIB_RUNNER_DIR/data"

    cat > "$LIB_RUNNER_DIR/Cargo.toml" <<EOF
[package]
name = "flowlog_lib_runner"
version = "0.0.0"
edition = "2021"
publish = false

[dependencies]
# Both flowlog-runtime and flowlog-build are path-pinned to the in-repo
# crates so a local change to either is exercised by the lib-mode test
# suites. (Pre-leanness this pinned flowlog-runtime to crates.io 0.2,
# which silently masked any local-only runtime change.)
flowlog-runtime = { path = "${ROOT_DIR}/flowlog-runtime" }
serde = { version = "1", features = ["derive"] }

[build-dependencies]
flowlog-build = { path = "${ROOT_DIR}/flowlog-build" }

[workspace]

[profile.release]
opt-level = 3
EOF
}

###############################################################################
# build.rs synthesis
###############################################################################
#
# Honors optional globals:
#   LIB_RUNNER_STR_INTERN=1  -> Builder::string_intern(true)
#
# `test_dir` may be empty when called for a warm-up build.
write_build_rs() {
    local test_dir="$1"
    local include_lines=""
    if [[ -n "$test_dir" && -f "$test_dir/include_dirs" ]]; then
        while IFS= read -r line || [[ -n "$line" ]]; do
            [[ -z "$line" ]] && continue
            include_lines+="        std::path::PathBuf::from(\"$line\"),"$'\n'
        done < "$test_dir/include_dirs"
    fi

    local has_udf=0
    if [[ -n "$test_dir" && -f "$test_dir/udf.rs" ]]; then
        has_udf=1
    fi

    local knob_setters=""
    (( ${LIB_RUNNER_STR_INTERN:-0} )) && knob_setters+=$'        .string_intern(true)\n'

    local udf_setter=""
    (( has_udf )) && udf_setter=$'        .udf_file("udf.rs")\n'

    local builder_tail=""
    if [[ -n "$include_lines" ]]; then
        builder_tail+=$'        .compile(&["program.dl"], &include_dirs)'
    else
        builder_tail+=$'        .compile(&["program.dl"] as &[&str], &[] as &[&std::path::Path])'
    fi

    local include_decl=""
    if [[ -n "$include_lines" ]]; then
        include_decl=$'    let include_dirs: Vec<std::path::PathBuf> = vec![\n'"${include_lines}"$'    ];\n'
    fi

    # `cargo:rerun-if-changed` for every build-time input. Without these,
    # Cargo's default "rerun if any package file changed" heuristic is
    # unreliable across the rapid program.dl rewrites this runner does
    # (each fixture reuses the same crate dir), so the build script can skip
    # regenerating program.rs and the test silently runs against a stale
    # program (e.g. the warm-up crate's TC). Listing the inputs explicitly
    # pins the rebuild to the .dl / udf / include files.
    local rerun_lines
    rerun_lines=$'    println!("cargo:rerun-if-changed=program.dl");\n'
    rerun_lines+=$'    println!("cargo:rerun-if-changed=build.rs");\n'
    (( has_udf )) && rerun_lines+=$'    println!("cargo:rerun-if-changed=udf.rs");\n'
    if [[ -n "$test_dir" && -f "$test_dir/include_dirs" ]]; then
        while IFS= read -r line || [[ -n "$line" ]]; do
            [[ -z "$line" ]] && continue
            rerun_lines+="    println!(\"cargo:rerun-if-changed=${line}\");"$'\n'
        done < "$test_dir/include_dirs"
    fi

    cat > "${LIB_RUNNER_DIR}/build.rs" <<EOF
fn main() {
${rerun_lines}${include_decl}    let result = flowlog_build::Builder::default()
${knob_setters}${udf_setter}${builder_tail};
    if let Err(err) = result {
        eprintln!("{err}");
        std::process::exit(1);
    }
}
EOF
}

###############################################################################
# main.rs synthesis
###############################################################################

# Emit a block that reads `data/<csv>`, parses each line into the relation's
# user struct, and pushes the resulting Vec through `insert_batch_<rel>`.
gen_csv_loader() {
    local dl_file="$1"
    local lower_name="$2"
    local csv="$3"

    local typed_fields
    typed_fields=$(parse_decl_typed_fields "$dl_file" "$lower_name") || {
        echo "// no decl for $lower_name" >&2
        return 1
    }

    local pascal
    pascal=$(pascal_case "$lower_name")

    # Build a positional row literal: `(parse_col_0, parse_col_1, ...)`, or
    # `RowN(...)` past 12 columns. The user-facing type `rel::<Pascal>` is a
    # row alias; no named fields, no keyword-collision concerns.
    local tuple_exprs=""
    local first=1
    local arity=0
    for pair in $typed_fields; do
        local dltype="${pair#*:}"
        local expr
        expr=$(parse_col_expr "$dl_file" "cols.next().unwrap()" "$dltype")
        if (( first )); then
            tuple_exprs="${expr}"
            first=0
        else
            tuple_exprs+=", ${expr}"
        fi
        arity=$((arity + 1))
    done
    # A nullary relation has no rows to push: every line decodes as the
    # fact, a blank one included, as in the binary, so a file with any line
    # sets it.
    if (( arity == 0 )); then
        cat <<EOF
    {
        let __src = std::fs::read_to_string("data/${csv}")
            .expect("read data/${csv}");
        if __src.lines().next().is_some() {
            engine.set_${lower_name}();
        }
    }
EOF
        return 0
    fi
    if (( arity == 1 )); then
        tuple_exprs+=","
    fi

    # Splice the .input `delimiter=` value directly into a Rust char literal.
    # Both flowlog `.dl` source and Rust use the same `\t`/`\n`/`\r`/`\\`/`\0`
    # escape spelling, so the raw param is already valid Rust char syntax.
    local delim
    delim=$(input_delimiter_for "$dl_file" "$lower_name")

    # Rows split as the binary's reader splits them: a line ends at `\n` and
    # drops one `\r` before it, or at the end of the file, where
    # `str::lines` would keep it. An empty line is skipped, but a line of
    # white space is a row.
    cat <<EOF
    {
        let __src = std::fs::read_to_string("data/${csv}")
            .expect("read data/${csv}");
        let __items: Vec<${pascal}> = __src
            .split_terminator('\n')
            .map(|l| l.strip_suffix('\r').unwrap_or(l))
            .filter(|l| !l.is_empty())
            .map(|l| {
                let mut cols = l.split('${delim}');
                $(_row_ctor "$arity")(${tuple_exprs})
            })
            .collect();
        engine.insert_${lower_name}(__items);
    }
EOF
}

# Build the writer block for one output relation.
#
# The caller controls the output filename via `output_basename` (3rd arg).
# Unit mode passes the lowercase stem (`reach`); complex mode may pass the
# same or a suffixed form; the complex verifier accepts either.
#
# For nullary IDBs (no fields), writes `True` if the bool is set.
gen_writer_block() {
    local dl_file="$1"
    local lower_name="$2"
    local output_basename="$3"

    local fields
    fields=$(parse_decl_fields "$dl_file" "$lower_name") || {
        echo "// no decl for $lower_name" >&2
        return 1
    }

    if [[ -z "$fields" ]]; then
        cat <<EOF
    {
        let f = std::fs::File::create("output/${output_basename}")
            .expect("create output/${output_basename}");
        let mut w = std::io::BufWriter::new(f);
        if results.${lower_name} {
            writeln!(w, "True").expect("write");
        }
        w.flush().expect("flush");
    }
EOF
        return 0
    fi

    # `.output Rel(delimiter="...")` controls the column separator; the raw
    # value uses the same escape spelling Rust's `format!` accepts (`\t`,
    # `\n`, `\r`, `\\`), so it's spliced directly into the format string.
    local delim
    delim=$(output_delimiter_for "$dl_file" "$lower_name")

    # Per-column formatting. The user-facing relation is a positional tuple
    # (`r.0, r.1, ...`); a column whose declared type is itself a `.type` tuple is
    # rendered in the FlowLog tuple form `(a, b)` (via `fmt_col_expr`) so the
    # output matches the binary-mode serializer. Other columns use `Display`.
    local typed_fields
    typed_fields=$(parse_decl_typed_fields "$dl_file" "$lower_name")
    local fmt="" accessors="" i=0 first=1 pair dltype expr
    for pair in $typed_fields; do
        dltype="${pair#*:}"
        expr=$(fmt_col_expr "$dl_file" "r.${i}" "$dltype")
        if (( first )); then
            fmt="{}"; accessors="$expr"; first=0
        else
            fmt+="${delim}{}"; accessors+=", $expr"
        fi
        i=$((i + 1))
    done

    cat <<EOF
    {
        let f = std::fs::File::create("output/${output_basename}")
            .expect("create output/${output_basename}");
        let mut w = std::io::BufWriter::new(f);
        for r in &results.${lower_name} {
            writeln!(w, "${fmt}", ${accessors}).expect("write");
        }
        w.flush().expect("flush");
    }
EOF
}

# Rust helpers that both synthesized mains share: the recursion limit in
# `RECURSION_LIMIT`, and the writer of `output/warnings`.
gen_runtime_fns() {
    cat <<'EOF'
/// The recursion limit in `RECURSION_LIMIT`: `error:N` or `return:N`, as
/// the binary's `--error-at-recursion-limit N` or
/// `--return-at-recursion-limit N` sets it. Unset -> the default.
fn recursion_limit() -> flowlog_runtime::RecursionLimit {
    use flowlog_runtime::RecursionLimit;
    let Ok(limit) = std::env::var("RECURSION_LIMIT") else {
        return RecursionLimit::MAX;
    };
    let iterations = |n: &str| {
        std::num::NonZero::new(n.parse().expect("a recursion limit up to 65535"))
            .expect("a positive recursion limit")
    };
    match limit.split_once(':') {
        Some(("error", n)) => RecursionLimit::error_at(iterations(n)),
        Some(("return", n)) => RecursionLimit::return_at(iterations(n)),
        _ => panic!("RECURSION_LIMIT is error:N or return:N, not {limit}"),
    }
}

/// Appends each warning to `output/warnings`, as the binary prints it.
fn write_warnings(warnings: &[std::string::String]) {
    if warnings.is_empty() {
        return;
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open("output/warnings")
        .expect("open output/warnings");
    for warning in warnings {
        writeln!(file, "warning: {warning}").expect("write a warning");
    }
}
EOF
}

# Synthesize a fresh main.rs that drives the engine for the current test.
#
# Reads `WORKERS` (unset or unparseable -> 1 worker) and `RECURSION_LIMIT`
# from the environment, as `gen_runtime_fns` describes.
write_main_rs() {
    local dl_file="$1"
    local main_rs="${LIB_RUNNER_DIR}/src/main.rs"

    # Inputs: for each .input relation, find its data file (honouring any
    # `filename="..."` override on the .input directive) and emit a loader.
    local load_calls=""
    while IFS= read -r rel; do
        [[ -n "$rel" ]] || continue
        local declared_csv csv_path
        declared_csv=$(parse_input_filename "$dl_file" "$rel")
        csv_path=$(find_csv_case_insensitive "${LIB_RUNNER_DIR}/data" "$declared_csv")
        [[ -n "$csv_path" ]] || continue
        load_calls+=$(gen_csv_loader "$dl_file" "$rel" "$(basename "$csv_path")")$'\n'
    done < <(parse_input_relations "$dl_file")

    # Output writers; one block per `.output` relation. File name
    # is the case-preserved `<RawName>.csv` (via output_filename_for), matching
    # the compiler's Souffle-compat convention that compare_expected_outputs
    # diffs against.
    local writer_blocks=""
    local lower
    while IFS= read -r lower; do
        [[ -n "$lower" ]] || continue
        local block fname
        fname=$(output_filename_for "$dl_file" "$lower")
        block=$(gen_writer_block "$dl_file" "$lower" "$fname")
        writer_blocks+="${block}"$'\n'
    done < <(parse_output_relations "$dl_file")

    local runtime_fns
    runtime_fns=$(gen_runtime_fns)

    cat > "$main_rs" <<EOF
// Auto-generated by tests/lib/runner_synth.sh; do not edit.
#![allow(unused_imports, dead_code)]
#![recursion_limit = "${LIB_RUNNER_RUSTC_RECURSION_LIMIT:-128}"]

pub mod prog {
    include!(concat!(env!("OUT_DIR"), "/program.rs"));
}

use prog::BatchEngine;
use prog::rel::*;
use std::io::Write;

fn main() {
    std::fs::create_dir_all("output").expect("create output dir");

    let workers: usize = std::env::var("WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);

    let mut engine = BatchEngine::with_recursion_limit(workers, recursion_limit());
${load_calls}
    // A failed run prints its error and exits 1, as the binary does.
    let results = engine.run().unwrap_or_else(|error| {
        eprintln!("{error}");
        std::process::exit(1)
    });
    write_warnings(&results.warnings);

${writer_blocks}
}

${runtime_fns}
EOF
}

###############################################################################
# Incremental-mode main.rs synthesis
###############################################################################
#
# Reads binary-inc fixtures (`commands.txt` transcript + `<rel>_t<N>`
# per-epoch delta expected files) and drives `IncrementalEngine`
# through typed insert/remove/set/unset calls. Since the library returns
# full snapshots rather than per-epoch deltas, the synthesized main.rs
# keeps a host-side mirror of every output relation and diffs it against
# each new snapshot to reproduce the binary's `<cols>\t<+1|-1>` line format.

# Tuple-literal type for a relation, e.g. `(i32, i32)` or `(String,)`.
_inc_tuple_ty() {
    local dl_file="$1" rel="$2"
    local typed_fields
    typed_fields=$(parse_decl_typed_fields "$dl_file" "$rel") || return 1
    [[ -n "$typed_fields" ]] || { echo "()"; return 0; }
    local tys=""
    local arity=0 first=1
    for pair in $typed_fields; do
        local dltype="${pair#*:}"
        local ty
        ty=$(dl_to_rust_type_deep "$dl_file" "$dltype")
        if (( first )); then tys="$ty"; first=0; else tys+=", $ty"; fi
        arity=$((arity + 1))
    done
    _row_ty "$arity" "$tys"
}

# Format string + accessor list for a tuple with `arity` fields. Used by
# the delta-emission block to produce `1\t2\t+1`-style output lines.
# Echoes one line: `<fmt>|<accessors>`.
_inc_fmt_and_accessors() {
    local dl_file="$1" rel="$2"
    local typed_fields fmt="" accessors="" i=0 first=1 pair dltype expr
    typed_fields=$(parse_decl_typed_fields "$dl_file" "$rel")
    for pair in $typed_fields; do
        dltype="${pair#*:}"
        # Tuple columns render via `fmt_col_expr` (-> `(a, b)`); scalars use
        # `Display`. Base is the per-row tuple binding `t`.
        expr=$(fmt_col_expr "$dl_file" "t.${i}" "$dltype")
        if (( first )); then
            fmt="{}"; accessors="$expr"; first=0
        else
            fmt+="\t{}"; accessors+=", $expr"
        fi
        i=$((i + 1))
    done
    printf '%s|%s' "$fmt" "$accessors"
}

# Match arm for `insert <rel> <tuple>` / `delete <rel> <tuple>` on a
# relation of positive arity.
_inc_put_arm_nonnullary() {
    local dl_file="$1" rel="$2"
    local typed_fields arity=0 parse_lines=""
    typed_fields=$(parse_decl_typed_fields "$dl_file" "$rel") || return 1
    local i=0
    for pair in $typed_fields; do
        local dltype="${pair#*:}"
        local parse_expr
        parse_expr=$(parse_col_expr "$dl_file" "cols[${i}]" "$dltype")
        (( arity > 0 )) && parse_lines+=$'\n'
        parse_lines+="                        ${parse_expr},"
        arity=$((arity + 1))
        i=$((i + 1))
    done
    local tuple_ty
    tuple_ty=$(_inc_tuple_ty "$dl_file" "$rel")

    cat <<EOF
                    "${rel}" => {
                        let cols: Vec<&str> = tuple_str.split(',').collect();
                        if cols.len() != ${arity} {
                            eprintln!("bad ${rel} tuple: {}", tuple_str);
                            continue;
                        }
                        let v: ${tuple_ty} = $(_row_ctor "$arity")(
${parse_lines}
                        );
                        if insert {
                            engine.insert_${rel}(vec![v]);
                        } else {
                            engine.remove_${rel}(vec![v]);
                        }
                    }
EOF
}

# Match arm for `insert <rel>` / `delete <rel>` on a nullary relation,
# whose tuple is empty.
_inc_put_arm_nullary() {
    local rel="$1"
    cat <<EOF
                    "${rel}" => {
                        if insert {
                            engine.set_${rel}();
                        } else {
                            engine.unset_${rel}();
                        }
                    }
EOF
}

# Match arm for `insert <rel> @<path>` / `delete <rel> @<path>` on a
# nullary relation: every row decodes as the fact, as in the binary, so
# each row, a blank one included, asserts or retracts it once.
_inc_file_arm_nullary() {
    local rel="$1"
    cat <<EOF
                    "${rel}" => {
                        for _ in content.lines() {
                            if insert {
                                engine.set_${rel}();
                            } else {
                                engine.unset_${rel}();
                            }
                        }
                    }
EOF
}

# Match arm for `insert <rel> @<path>` / `delete <rel> @<path>` on a
# relation of positive arity, its rows split as `gen_csv_loader` splits them.
_inc_file_arm_nonnullary() {
    local dl_file="$1" rel="$2"
    local typed_fields arity=0 parse_lines=""
    typed_fields=$(parse_decl_typed_fields "$dl_file" "$rel") || return 1
    local i=0
    for pair in $typed_fields; do
        local dltype="${pair#*:}"
        local parse_expr
        parse_expr=$(parse_col_expr "$dl_file" "cols[${i}]" "$dltype")
        (( arity > 0 )) && parse_lines+=$'\n'
        parse_lines+="                                ${parse_expr},"
        arity=$((arity + 1))
        i=$((i + 1))
    done
    local tuple_ty
    tuple_ty=$(_inc_tuple_ty "$dl_file" "$rel")

    cat <<EOF
                    "${rel}" => {
                        let items: Vec<${tuple_ty}> = content
                            .split_terminator('\n')
                            .map(|l| l.strip_suffix('\r').unwrap_or(l))
                            .filter(|l| !l.is_empty())
                            .map(|l| {
                                let cols: Vec<&str> = l.split(',').collect();
                                $(_row_ctor "$arity")(
${parse_lines}
                                )
                            })
                            .collect();
                        if insert {
                            engine.insert_${rel}(items);
                        } else {
                            engine.remove_${rel}(items);
                        }
                    }
EOF
}

# Match arm for any command on a static relation. The engine offers a
# static relation only an insert staged before the first commit, which the
# preload epoch spends, so every command is refused as the binary refuses it.
_inc_static_arm() {
    local rel="$1"
    cat <<EOF
                    "${rel}" => {
                        eprintln!("relation ${rel} is static and cannot change after its initial load");
                    }
EOF
}

# Rewrites a mutable relation's command arm into an append relation's: the
# engine offers an append relation no removal, so the arm's `delete` branch
# becomes the refusal the binary gives it.
_inc_append_only() {
    local rel="$1"
    sed -E "s/engine\.(remove|unset)_${rel}\(.*\);/eprintln!(\"relation ${rel} is append and accepts no deletion\");/"
}

# Prints the mutability `rel`'s `.decl` declares, `static`, `append`, or
# `mutable`, across the .dl file and any sibling included files. An input
# that declares nothing is static.
relation_mutability() {
    local dl_file="$1" rel="$2"
    local name="${rel##*·}"
    local decl
    while IFS= read -r f; do
        [[ -f "$f" ]] || continue
        decl=$(grep -iE "^[[:space:]]*\.decl[[:space:]]+${name}[[:space:]]*\([^)]*\)" "$f" 2>/dev/null | head -1)
        [[ -n "$decl" ]] || continue
        if [[ "$decl" =~ \)[[:space:]]*append($|[^[:alnum:]_]) ]]; then
            echo append
        elif [[ "$decl" =~ \)[[:space:]]*mutable($|[^[:alnum:]_]) ]]; then
            echo mutable
        else
            echo static
        fi
        return 0
    done < <(all_dl_files "$dl_file")
    echo static
}

# Per-output running-count state declaration. The engine returns raw
# DD multiplicity deltas, so the runner tracks counts itself to recover
# set-membership transitions for the expected fixture format. Rows are
# counted by their rendered line, which the expected files compare, so a
# float column (neither `Eq` nor `Hash`) needs no key type of its own.
_inc_prev_decl() {
    local dl_file="$1" rel="$2"
    local fields
    fields=$(parse_decl_fields "$dl_file" "$rel") || return 1
    if [[ -z "$fields" ]]; then
        echo "    let mut prev_count_${rel}: i64 = 0;"
        return 0
    fi
    echo "    let mut prev_counts_${rel}: HashMap<String, i64> = HashMap::new();"
}

# Per-output delta emission block, run inside the "commit" match arm.
#
# Non-nullary: fold this commit's `Vec<(tuple, i32)>` into per-tuple
# diffs, then for each tuple compare prev count vs new count to detect
# set-membership transitions. Emit `<cols>\t+1` for 0->positive and
# `<cols>\t-1` for positive->0; suppress count-only changes that don't
# cross zero. Sorted for deterministic output.
#
# Nullary: same logic over a single running count; write "True"
# whenever the unit fact crosses 0, matching binary-mode behavior.
_inc_delta_block() {
    local dl_file="$1" rel="$2"
    local fields
    # Per-epoch delta filename base: `<RawName>` (case-preserved), so the
    # written path is `<RawName>_t<N>.csv`; `_t<N>` injected before the
    # extension, matching the compiler's incremental output convention.
    local out_base
    out_base=$(output_filename_for "$dl_file" "$rel")
    out_base="${out_base%.csv}"
    fields=$(parse_decl_fields "$dl_file" "$rel") || return 1
    if [[ -z "$fields" ]]; then
        cat <<EOF
                {
                    let diff = results.${rel} as i64;
                    let new_count = prev_count_${rel} + diff;
                    let was_true = prev_count_${rel} > 0;
                    let is_true = new_count > 0;
                    let path = format!("output/${out_base}_t{}.csv", commit_num);
                    let mut f = std::fs::File::create(&path).expect("create");
                    if was_true != is_true {
                        writeln!(f, "True").unwrap();
                    }
                    prev_count_${rel} = new_count;
                }
EOF
        return 0
    fi
    local fmt_acc fmt accessors
    fmt_acc=$(_inc_fmt_and_accessors "$dl_file" "$rel")
    fmt="${fmt_acc%|*}"
    accessors="${fmt_acc#*|}"

    cat <<EOF
                {
                    let mut commit_diffs: HashMap<String, i64> = HashMap::new();
                    for (t, diff) in results.${rel} {
                        let row = format!("${fmt}", ${accessors});
                        *commit_diffs.entry(row).or_insert(0) += diff as i64;
                    }
                    let mut lines: Vec<String> = Vec::new();
                    for (row, diff) in commit_diffs {
                        let prev_count = prev_counts_${rel}.get(&row).copied().unwrap_or(0i64);
                        let new_count = prev_count + diff;
                        let was_in = prev_count > 0;
                        let is_in = new_count > 0;
                        if !was_in && is_in {
                            lines.push(format!("{row}\t+1"));
                        } else if was_in && !is_in {
                            lines.push(format!("{row}\t-1"));
                        }
                        if new_count == 0 {
                            prev_counts_${rel}.remove(&row);
                        } else {
                            prev_counts_${rel}.insert(row, new_count);
                        }
                    }
                    lines.sort();
                    let path = format!("output/${out_base}_t{}.csv", commit_num);
                    let mut f = std::fs::File::create(&path).expect("create");
                    for line in &lines {
                        writeln!(f, "{}", line).unwrap();
                    }
                }
EOF
}

# Synthesize an inc-mode `main.rs`. Mirrors `write_main_rs` (batch) in
# entry-point shape; reads WORKERS and RECURSION_LIMIT from env, stages
# inputs, and writes to `output/`; but drives `Transaction`-scoped commits
# from `commands.txt` and emits per-commit delta files keyed to the
# commit index, and each commit's warnings, as the binary prints them.
# A commit that fails, the preload's included, prints its error, as the
# binary does, and the transcript reads on: each later commit must fail
# with the same error, and the engine must drop before the run exits 1.
write_main_rs_inc() {
    local dl_file="$1"
    local main_rs="${LIB_RUNNER_DIR}/src/main.rs"

    # Collect per-EDB arms + per-output prev state + delta blocks.
    local put_arms="" file_arms=""
    local rel fields mutability
    while IFS= read -r rel; do
        [[ -n "$rel" ]] || continue
        fields=$(parse_decl_fields "$dl_file" "$rel") || true
        mutability=$(relation_mutability "$dl_file" "$rel")
        case "$mutability:$fields" in
            static:*)
                put_arms+=$(_inc_static_arm "$rel")$'\n'
                file_arms+=$(_inc_static_arm "$rel")$'\n'
                ;;
            append:)
                put_arms+=$(_inc_put_arm_nullary "$rel" | _inc_append_only "$rel")$'\n'
                file_arms+=$(_inc_file_arm_nullary "$rel" | _inc_append_only "$rel")$'\n'
                ;;
            append:*)
                put_arms+=$(_inc_put_arm_nonnullary "$dl_file" "$rel" | _inc_append_only "$rel")$'\n'
                file_arms+=$(_inc_file_arm_nonnullary "$dl_file" "$rel" | _inc_append_only "$rel")$'\n'
                ;;
            mutable:)
                put_arms+=$(_inc_put_arm_nullary "$rel")$'\n'
                file_arms+=$(_inc_file_arm_nullary "$rel")$'\n'
                ;;
            mutable:*)
                put_arms+=$(_inc_put_arm_nonnullary "$dl_file" "$rel")$'\n'
                file_arms+=$(_inc_file_arm_nonnullary "$dl_file" "$rel")$'\n'
                ;;
        esac
    done < <(parse_input_relations "$dl_file")

    local prev_decls="" delta_blocks=""
    while IFS= read -r rel; do
        [[ -n "$rel" ]] || continue
        prev_decls+=$(_inc_prev_decl "$dl_file" "$rel")$'\n'
        delta_blocks+=$(_inc_delta_block "$dl_file" "$rel")$'\n'
    done < <(parse_output_relations "$dl_file")

    # Preload epoch; generated iff any EDB is declared `IO="file"` or the
    # program has inline facts, the same condition as the binary's
    # (`flowlog-compiler/src/io/input.rs`). Binary-mode runs an implicit
    # preload commit before the first user command (loading the declared
    # files and inline facts into the engine) and surfaces the result as
    # `<rel>_t1`. We mirror that here by injecting an explicit
    # first-commit block so fixture commit indices stay aligned; the
    # engine applies inline facts at its first commit on its own.
    local preload_inserts="" preload_block=""
    local needs_preload=0
    # An inline fact is a whole line `Name(...).` with no `:-`.
    if grep -qE '^[[:space:]]*[A-Za-z_][A-Za-z0-9_]*\([^:]*\)[[:space:]]*\.[[:space:]]*$' "$dl_file"; then
        needs_preload=1
    fi
    while IFS= read -r rel; do
        [[ -n "$rel" ]] || continue
        local fname
        fname=$(file_backed_filename "$dl_file" "$rel") || continue
        needs_preload=1
        fields=$(parse_decl_fields "$dl_file" "$rel") || true
        # Each row of a nullary relation's file asserts the fact once, a
        # blank one included, as in the binary.
        if [[ -z "$fields" ]]; then
            preload_inserts+=$(cat <<EOF
        if let Ok(content) = std::fs::read_to_string("${fname}") {
            for _ in content.lines() {
                engine.set_${rel}();
            }
        }
EOF
)$'\n'
            continue
        fi
        local typed_fields
        typed_fields=$(parse_decl_typed_fields "$dl_file" "$rel")
        local parse_lines="" i=0
        for pair in $typed_fields; do
            local dltype="${pair#*:}"
            local parse_expr
            parse_expr=$(parse_col_expr "$dl_file" "cols[${i}]" "$dltype")
            (( i > 0 )) && parse_lines+=$'\n'
            parse_lines+="                    ${parse_expr},"
            i=$((i + 1))
        done
        local tuple_ty
        tuple_ty=$(_inc_tuple_ty "$dl_file" "$rel")
        preload_inserts+=$(cat <<EOF
        if let Ok(content) = std::fs::read_to_string("${fname}") {
            let items: Vec<${tuple_ty}> = content
                .split_terminator('\n')
                .map(|l| l.strip_suffix('\r').unwrap_or(l))
                .filter(|l| !l.is_empty())
                .map(|l| {
                    let cols: Vec<&str> = l.split(',').collect();
                    $(_row_ctor "$i")(
${parse_lines}
                    )
                })
                .collect();
            if !items.is_empty() {
                engine.insert_${rel}(items);
            }
        }
EOF
)$'\n'
    done < <(parse_input_relations "$dl_file")

    if (( needs_preload )); then
        preload_block=$(cat <<EOF
    {
        engine.begin();
${preload_inserts}
        commit_num += 1;
        match engine.commit() {
            Ok(results) => {
                write_warnings(&results.warnings);
${delta_blocks}
            }
            Err(error) => record_failure(&mut failure, error),
        }
    }
EOF
)
    fi

    local runtime_fns
    runtime_fns=$(gen_runtime_fns)

    cat > "$main_rs" <<EOF
// Auto-generated by tests/lib/runner_synth.sh; do not edit.
#![allow(unused_imports, dead_code, unused_mut, unused_variables)]
#![recursion_limit = "${LIB_RUNNER_RUSTC_RECURSION_LIMIT:-128}"]

pub mod prog {
    include!(concat!(env!("OUT_DIR"), "/program.rs"));
}

use prog::IncrementalEngine;
use std::collections::{HashMap, HashSet};
use std::io::Write;

fn main() {
    std::fs::create_dir_all("output").expect("mkdir output");

    let workers: usize = std::env::var("WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let mut engine = IncrementalEngine::with_recursion_limit(workers, recursion_limit());

${prev_decls}

    let mut commit_num: u32 = 0;
    let mut failure: Option<String> = None;

${preload_block}

    let cmds = std::fs::read_to_string("commands.txt").expect("read commands.txt");

    for raw_line in cmds.lines() {
        let line = raw_line.trim();
        if line.is_empty() { continue; }
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() { continue; }
        let head = parts[0].to_ascii_lowercase();
        match head.as_str() {
            "begin" | "txn" => engine.begin(),
            "commit" | "done" => {
                commit_num += 1;
                match engine.commit() {
                    Ok(results) => {
                        assert!(failure.is_none(), "commit {commit_num} succeeded after a failed run");
                        write_warnings(&results.warnings);
${delta_blocks}
                    }
                    Err(error) => record_failure(&mut failure, error),
                }
            }
            "abort" | "rollback" => engine.abort(),
            "insert" | "delete" => {
                let insert = head == "insert";
                if parts.len() < 2 || parts.len() > 3 {
                    eprintln!("{}: bad args: {}", head, line);
                    continue;
                }
                let rel = parts[1];
                // A nullary relation's fact is the empty tuple.
                let arg = parts.get(2).copied().unwrap_or("");
                match arg.strip_prefix('@') {
                    Some(path) => {
                        let content = std::fs::read_to_string(path).expect("read file");
                        match rel {
${file_arms}                            _ => eprintln!("unknown rel: {}", rel),
                        }
                    }
                    None => {
                        let tuple_str = arg;
                        match rel {
${put_arms}                            _ => eprintln!("unknown rel: {}", rel),
                        }
                    }
                }
            }
            "quit" | "exit" | "q" => break,
            _ => {}
        }
    }

    // Dropping a failed engine must return, as for any other.
    drop(engine);
    if failure.is_some() {
        std::process::exit(1);
    }
}

/// Records a failed commit's error. The first is printed, as the binary
/// prints it before it quits; a failed engine fails every later commit
/// alike, so each later error must match the first.
fn record_failure(failure: &mut Option<String>, error: flowlog_runtime::RuntimeError) {
    let error = error.to_string();
    match failure {
        None => {
            eprintln!("{error}");
            *failure = Some(error);
        }
        Some(first) => assert_eq!(*first, error, "a later commit failed with another error"),
    }
}

${runtime_fns}
EOF
}
