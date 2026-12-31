//! Pest parser binding and the token readers over its output.
//!
//! [`FlowLogParser`] and [`Rule`] are generated from `grammar.pest`. The
//! readers each pull one value off a raw token: a span, or a decoded
//! string literal.

use flowlog_common::FileId;
use flowlog_common::Span;
use litrs::StringLit;
use pest::iterators::Pair;
use pest_derive::Parser;

use crate::error::ParseError;

/// Pest parser over individual grammar rules; most consumers want
/// [`parse_file`](crate::parse_file) or [`parse_str`](crate::parse_str).
/// The generated [`Rule`] enum mirrors `grammar.pest` and is not a
/// stability surface.
#[derive(Parser)]
#[grammar = "grammar.pest"]
pub(crate) struct FlowLogParser;

/// Returns the [`Span`] of `pair` in `file`, from its first token to its
/// last: no whitespace or comment after it is covered.
pub(crate) fn span_of(pair: &Pair<Rule>, file: FileId) -> Span {
    let start = pair.as_span().start();
    Span::new(file, start as u32, token_end(pair) as u32)
}

/// Returns the offset just past the last token of `pair`.
#[must_use]
fn token_end(pair: &Pair<Rule>) -> usize {
    // Pest's own end can run past the last token: `a ~ b?` skips the
    // whitespace and comments before `b` and keeps them when `b` is absent.
    // A `.decl` with no mutability, or a rule with no `.plan`, would reach
    // the start of the next item, and a diagnostic would underline both.
    let span = pair.as_span();
    if !ends_in_skipped(&span) {
        return span.end();
    }

    // The pairs that end where `pair` does and end in skipped text too,
    // from `pair` inward. The walk stops at the first pair that ends at a
    // token, so a group nested in another costs each a few steps, not its
    // whole depth. A loop, not a recursion: a deeply nested expression is
    // as deep here.
    let mut enclosing = Vec::new();
    let mut innermost = pair.clone();
    while let Some(last_child) = innermost.clone().into_inner().next_back() {
        enclosing.push(innermost);
        innermost = last_child;
        if !ends_in_skipped(&innermost.as_span()) {
            break;
        }
    }

    // `innermost` ends at a token, as its text says or as a pair with no
    // child does, so it ends where pest says: its text is not scanned,
    // since a string may hold `//` or `#`.
    let input = span.get_input();
    let mut end = innermost.as_span().end();
    let outward = enclosing.iter().rev();
    for parent in outward {
        // After a rule's last child come only its closing punctuation and
        // what pest skipped, so a `#` or `//` there starts a comment, which
        // runs to the line's end: `\n`, or a `\r` alone.
        let tail_start = end;
        let tail = &input[tail_start..parent.as_span().end().max(tail_start)];
        let mut rest = tail;
        while let Some(first) = rest.chars().next() {
            if rest.starts_with('#') || rest.starts_with("//") {
                rest = rest
                    .find(['\n', '\r'])
                    .map_or("", |line_end| &rest[line_end..]);
            } else {
                rest = &rest[first.len_utf8()..];
                if !first.is_whitespace() {
                    end = tail_start + (tail.len() - rest.len());
                }
            }
        }
    }
    end
}

/// Whether `span` may end in text pest skipped, not at a token. What pest
/// skips and keeps is whitespace, or a comment that runs to the end of the
/// input; every other span ends at its last token.
fn ends_in_skipped(span: &pest::Span) -> bool {
    span.as_str().ends_with(char::is_whitespace) || span.end() == span.get_input().len()
}

/// Decodes a `string` token (quotes and any `r`/`#` framing included)
/// into its value. FlowLog strings follow Rust string-literal syntax:
/// quoted strings with Rust's escape alphabet (including `\u{...}`),
/// and raw strings (`r"..."`, `r#"..."#`) with no escape processing;
/// `litrs` does the decoding. `Err` when the token is not a valid Rust
/// string literal, e.g. an unknown escape: regex patterns belong in raw
/// strings (`r"a\.b"`), not quoted ones.
pub(crate) fn decode_string(lexeme: &str, span: Span) -> Result<String, ParseError> {
    match StringLit::parse(lexeme) {
        Ok(lit) => Ok(lit.into_value().into_owned()),
        Err(e) => Err(ParseError::InvalidStringLiteral {
            span,
            reason: e.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use pest::Parser as _;
    use pest::error::ErrorVariant;
    use rstest::rstest;

    use super::*;
    use crate::assert_err;
    use crate::test_harness::parse_pair;

    // Cases: source, the text its first item's span covers.
    #[rstest]
    #[case::a_decl_before_a_newline(".decl A(x: int32)\n.output A\n", ".decl A(x: int32)")]
    #[case::a_decl_before_a_comment(
        ".decl A(x: int32) // note\n# more\n.output A\n",
        ".decl A(x: int32)"
    )]
    #[case::a_decl_before_a_comment_that_ends_the_input(
        ".decl A(x: int32) // note",
        ".decl A(x: int32)"
    )]
    #[case::a_decl_with_a_mutability(
        ".decl A(x: int32) static\n.output A\n",
        ".decl A(x: int32) static"
    )]
    #[case::a_rule_before_a_newline("A(x) :- B(x).\n\nC(x) :- B(x).\n", "A(x) :- B(x).")]
    #[case::a_rule_with_a_plan(
        "A(x) :- B(x), C(x). .plan(2, 1)\nD(1).\n",
        "A(x) :- B(x), C(x). .plan(2, 1)"
    )]
    #[case::a_string_holding_comment_marks(
        ".input A(filename=\"a//b#c\")\n.output A\n",
        ".input A(filename=\"a//b#c\")"
    )]
    #[case::a_comment_ended_by_a_lone_carriage_return(
        ".decl A(x: int32 // note\r)\n.output A\n",
        ".decl A(x: int32 // note\r)"
    )]
    fn a_span_ends_at_the_last_token(#[case] source: &str, #[case] covered: &str) {
        let program = parse_pair(Rule::main_grammar, source);
        let item = program.into_inner().next().expect("one item");
        let span = span_of(&item, FileId::new(0));
        assert_eq!(&source[span.range()], covered);
    }

    #[rstest]
    #[case("as")]
    #[case("fn")]
    #[case("overridable")]
    #[case("static")]
    #[case("append")]
    #[case("mutable")]
    #[case("True")]
    #[case("False")]
    #[case("count")]
    #[case("sum")]
    #[case("min")]
    #[case("max")]
    #[case("mean")]
    fn keywords_cannot_be_identifiers(#[case] source: &str) {
        assert_eq!(
            FlowLogParser::parse(Rule::keyword, source)
                .unwrap()
                .as_str(),
            source
        );
        let err = FlowLogParser::parse(Rule::identifier, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    #[rstest]
    #[case("assert")]
    #[case("as_value")]
    #[case("as2")]
    #[case("_as")]
    #[case("As")]
    #[case("fn_name")]
    #[case("overridable_name")]
    #[case("static_rel")]
    #[case("appended")]
    #[case("mutable2")]
    #[case("TrueValue")]
    #[case("False_value")]
    #[case("summary")]
    #[case("min_x")]
    #[case("COUNT")]
    #[case("average")]
    #[case("match")]
    #[case("cat")]
    #[case("number")]
    #[case("type")]
    fn non_keywords_remain_complete_identifiers(#[case] source: &str) {
        let pairs = FlowLogParser::parse(Rule::identifier, source).unwrap();
        assert_eq!(pairs.as_str(), source);
    }

    #[rstest]
    #[case("?as")]
    #[case("?fn")]
    #[case("?overridable")]
    #[case("?static")]
    #[case("?append")]
    #[case("?mutable")]
    #[case("?True")]
    #[case("?False")]
    #[case("?sum")]
    fn prefixed_variables_may_contain_keyword_spellings(#[case] source: &str) {
        let pairs = FlowLogParser::parse(Rule::variable, source).unwrap();
        assert_eq!(pairs.as_str(), source);
    }

    /// The program entry retries a failed fact as a rule. Nested head
    /// operands must remain tractable across that outer choice (issue #355).
    #[rstest]
    #[case::complete(true)]
    #[case::unclosed(false)]
    fn nested_rule_heads_preserve_the_fact_rule_boundary(#[case] closed: bool) {
        let operand = format!("{}x{}", "f(".repeat(256), ")".repeat(256));
        let source = if closed {
            format!("H(g({operand}, y)) :- R(x).")
        } else {
            format!("H(g({operand}")
        };
        let result = FlowLogParser::parse(Rule::main_grammar, &source);
        if closed {
            assert_eq!(result.unwrap().as_str(), source);
        } else {
            assert!(matches!(
                result.unwrap_err().variant,
                ErrorVariant::ParsingError { .. }
            ));
        }
    }

    /// A `r#"..."#` line also reads as the relation `r`, a `#` comment, and a
    /// call whose `(` opens the next line. Only the raw string reading may
    /// recurse into the rest of the input.
    #[rstest]
    #[case::complete(true)]
    #[case::unclosed(false)]
    fn raw_string_lines_are_read_once(#[case] closed: bool) {
        let depth = 64;
        let open = "(r#\"x\"#%\n".repeat(depth);
        let source = if closed {
            format!("H(x) :- R(x), y = {open}x{}.", ")".repeat(depth))
        } else {
            format!("H(x) :- R(x), y = {open}")
        };
        let result = FlowLogParser::parse(Rule::main_grammar, &source);
        if closed {
            assert_eq!(result.unwrap().as_str(), source);
        } else {
            assert!(matches!(
                result.unwrap_err().variant,
                ErrorVariant::ParsingError { .. }
            ));
        }
    }

    #[rstest]
    #[case("R(?)")]
    #[case("R(? x)")]
    #[case("R(?\nx)")]
    #[case("R(?// gap\nx)")]
    #[case("R(?# gap\nx)")]
    #[case("R(??x)")]
    #[case("R(?_)")]
    #[case("R(?1x)")]
    #[case("R(?x?)")]
    #[case("R(x?y)")]
    fn malformed_variable_prefix_is_rejected(#[case] src: &str) {
        let err = FlowLogParser::parse(Rule::call_expr, src).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    #[rstest]
    #[case("?")]
    #[case("? x")]
    #[case("?\nx")]
    #[case("?// gap\nx")]
    #[case("?# gap\nx")]
    #[case("??x")]
    #[case("?_")]
    #[case("?1x")]
    #[case("?x?")]
    #[case("x?y")]
    fn malformed_attribute_prefix_is_rejected(#[case] name: &str) {
        let source = format!(".decl R({name}: symbol)");
        let err = FlowLogParser::parse(Rule::declaration, &source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    #[rstest]
    #[case(Rule::declaration, ".decl ?R(x: number)")]
    #[case(Rule::type_alias_decl, ".type ?T = number")]
    #[case(Rule::extern_fn, ".extern fn ?f(x: number) -> number")]
    #[case(Rule::extern_semilattice, ".extern semilattice ?f<number>")]
    #[case(Rule::call_expr, "?R(x)")]
    #[case(Rule::call_expr, "?f(x)")]
    fn variable_prefix_is_rejected_in_other_names(#[case] start_rule: Rule, #[case] src: &str) {
        let err = FlowLogParser::parse(start_rule, src).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    /// Every accepted form: Rust's escape alphabet decodes, raw strings
    /// pass through verbatim.
    #[rstest]
    #[case(r#""plain""#, "plain")]
    #[case(r#""""#, "")]
    #[case(r#""a\tb""#, "a\tb")]
    #[case(r#""a\nb""#, "a\nb")]
    #[case(r#""a\rb""#, "a\rb")]
    #[case(r#""a\0b""#, "a\0b")]
    #[case(r#""a\\b""#, "a\\b")]
    #[case(r#""a\"b""#, "a\"b")]
    #[case(r#""a\u{e9}b""#, "a\u{e9}b")]
    #[case(r#""a\x41b""#, "aAb")]
    #[case(r#"r"a\.b""#, "a\\.b")]
    #[case(r##"r#"a"b"#"##, "a\"b")]
    fn decode_string_accepts_rust_literals(#[case] lexeme: &str, #[case] expected: &str) {
        assert_eq!(
            decode_string(lexeme, Span::DUMMY).unwrap(),
            expected,
            "{lexeme}"
        );
    }

    /// Every refusal class: unknown escapes (Souffle would pass these
    /// through; we direct them to raw strings), malformed unicode
    /// escapes, and a trailing lone backslash.
    #[rstest]
    #[case(r#""a\.b""#)]
    #[case(r#""\d+""#)]
    #[case(r#""a\qb""#)]
    #[case(r#""\u{zz}""#)]
    #[case(r#""\u{110000}""#)]
    #[case(r#""a\""#)]
    fn decode_string_rejects_invalid_escapes(#[case] lexeme: &str) {
        assert_err!(
            decode_string(lexeme, Span::DUMMY),
            ParseError::InvalidStringLiteral { .. }
        );
    }
}
