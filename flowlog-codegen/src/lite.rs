//! Lite engines: the dataflow codegen generates for a batch program,
//! rewritten to call `flowlog_runtime::lite`, whose operators compute each
//! collection where they are called rather than build a timely dataflow to
//! step.
//!
//! [`rewrite`] takes the dataflow through two steps:
//!
//! 1. Point: each `flowlog_runtime::operators::X` path becomes
//!    `flowlog_runtime::lite::X`. A dataflow using an operator the lite
//!    runtime lacks, or naming timely or differential dataflow, is
//!    rejected.
//! 2. Split: a long list of statements splits into parts, each run in a
//!    function of its own, which the compiler optimizes apart from the
//!    others.

use std::collections::HashMap;
use std::mem;

use proc_macro2::Delimiter;
use proc_macro2::Group;
use proc_macro2::Ident;
use proc_macro2::Spacing;
use proc_macro2::Span;
use proc_macro2::TokenStream;
use proc_macro2::TokenTree;
use quote::format_ident;
use quote::quote;

use crate::CodegenError;

/// The operators `flowlog_runtime::lite` implements, under the names
/// `flowlog_runtime::operators` gives them.
const LITE_OPERATORS: &[&str] = &[
    "antijoin",
    "arrange",
    "arrange_self",
    "dedup",
    "filter",
    "join",
    "lookup",
    "lookup_range",
    "map",
    "map_in_place",
    "unit",
    "Variable",
    "New",
    "Outer",
];

/// Runtime modules only a dataflow can use.
const DATAFLOW_MODULES: &[&str] = &["timely", "differential_dataflow"];

/// The most statements in a part of the dataflow: see [`split_into_parts`].
const PART_LEN: usize = 64;

/// Returns `dataflow` rewritten for a lite engine, through the steps the
/// module lists, or [`CodegenError::LiteUnsupported`] when it uses what the
/// lite runtime lacks.
pub(crate) fn rewrite(dataflow: &TokenStream) -> Result<TokenStream, CodegenError> {
    let mut nodes = Node::list(dataflow.clone());
    point_at_lite(&mut nodes)?;
    split_into_parts(&mut nodes, PART_LEN);
    Ok(Node::stream(nodes))
}

// =============================================================================
// Tokens
// =============================================================================

/// A token tree whose groups can be edited in place.
enum Node {
    Token(TokenTree),
    Group(Delimiter, Span, Vec<Node>),
}

impl Node {
    fn list(stream: TokenStream) -> Vec<Self> {
        stream
            .into_iter()
            .map(|token| match token {
                TokenTree::Group(group) => {
                    Self::Group(group.delimiter(), group.span(), Self::list(group.stream()))
                }
                token => Self::Token(token),
            })
            .collect()
    }

    fn stream(nodes: Vec<Self>) -> TokenStream {
        nodes
            .into_iter()
            .map(|node| match node {
                Self::Token(token) => token,
                Self::Group(delimiter, span, nodes) => {
                    let mut group = Group::new(delimiter, Self::stream(nodes));
                    group.set_span(span);
                    TokenTree::Group(group)
                }
            })
            .collect()
    }

    fn is_ident(&self, name: &str) -> bool {
        matches!(self, Self::Token(TokenTree::Ident(ident)) if ident == name)
    }

    fn is_punct(&self, ch: char) -> bool {
        matches!(self, Self::Token(TokenTree::Punct(punct)) if punct.as_char() == ch)
    }
}

/// Returns `true` if `nodes[index]` and `nodes[index + 1]` spell `::`.
fn is_separator(nodes: &[Node], index: usize) -> bool {
    matches!(
        (nodes.get(index), nodes.get(index + 1)),
        (Some(Node::Token(TokenTree::Punct(first))), Some(Node::Token(TokenTree::Punct(second))))
            if first.as_char() == ':' && first.spacing() == Spacing::Joint && second.as_char() == ':'
    )
}

/// Returns `true` if `nodes` hold the ident `name`, in nested groups too.
fn holds(nodes: &[Node], name: &str) -> bool {
    nodes.iter().any(|node| match node {
        Node::Group(_, _, children) => holds(children, name),
        Node::Token(_) => node.is_ident(name),
    })
}

// =============================================================================
// Point
// =============================================================================

/// [`rewrite`]'s first step: points each `flowlog_runtime::operators::X`
/// path under `nodes` at `flowlog_runtime::lite::X`.
fn point_at_lite(nodes: &mut [Node]) -> Result<(), CodegenError> {
    for index in 0..nodes.len() {
        if let Some(module) = runtime_module(nodes, index) {
            let name = module.to_string();
            if DATAFLOW_MODULES.contains(&name.as_str()) {
                let reason = format!("it uses `{name}`");
                return Err(CodegenError::LiteUnsupported(reason));
            }
            if name == "operators" {
                let Some(operator) = segment_after(nodes, index) else {
                    return Err(CodegenError::internal(
                        "a `flowlog_runtime::operators` path names no operator",
                    ));
                };
                if !LITE_OPERATORS.contains(&operator.as_str()) {
                    let reason = format!("it uses the dataflow operator `{operator}`");
                    return Err(CodegenError::LiteUnsupported(reason));
                }
                let lite = Ident::new("lite", module.span());
                nodes[index] = Node::Token(TokenTree::Ident(lite));
            }
        }
        if let Node::Group(_, _, children) = &mut nodes[index] {
            point_at_lite(children)?;
        }
    }
    Ok(())
}

/// The module `nodes[index]` names, when it is a module of
/// `flowlog_runtime`: the path segment right after `flowlog_runtime ::`.
fn runtime_module(nodes: &[Node], index: usize) -> Option<Ident> {
    let Node::Token(TokenTree::Ident(module)) = &nodes[index] else {
        return None;
    };
    let after_runtime = index >= 3
        && is_separator(nodes, index - 2)
        && nodes[index - 3].is_ident("flowlog_runtime");
    after_runtime.then(|| module.clone())
}

/// The path segment after `nodes[index]`, past its `::`.
fn segment_after(nodes: &[Node], index: usize) -> Option<String> {
    match nodes.get(index + 3) {
        Some(Node::Token(TokenTree::Ident(segment))) if is_separator(nodes, index + 1) => {
            Some(segment.to_string())
        }
        _ => None,
    }
}

// =============================================================================
// Split
// =============================================================================

/// Keywords that start an item. An item is in scope across its whole
/// block, and its body cannot read the block's bindings.
const ITEMS: &[&str] = &[
    "const", "enum", "extern", "fn", "impl", "mod", "static", "struct", "trait", "type", "union",
    "use",
];

/// [`rewrite`]'s second step: splits the statements of the block `nodes`
/// into parts of at most `part_len`. Each part is a closure that
/// `flowlog_runtime::lite::outline` runs in a function of its own, and
/// that returns the bindings the statements after it read:
///
/// ```text
/// let (a, b) = ::flowlog_runtime::lite::outline(|| { ..; (a, b) });
/// ```
///
/// An optimizer's time on a function grows faster than the function: one
/// function of a large program's thousands of statements takes it
/// minutes. A part's closure captures what its statements read, and drops
/// at its end each binding no later statement reads.
///
/// A part returns its bindings immutable, an item is in scope across its
/// whole block, and a `return` in a part would return from its closure: a
/// block that binds a name `mut`, or holds an item or a `return`, stays
/// whole.
fn split_into_parts(nodes: &mut Vec<Node>, part_len: usize) {
    // Past each statement's `;`.
    let ends: Vec<usize> = (0..nodes.len())
        .filter(|&index| nodes[index].is_punct(';'))
        .map(|index| index + 1)
        .collect();
    let lets = lets(nodes);
    if ends.len() <= part_len
        || lets
            .iter()
            .any(|statement| holds(&nodes[statement.start..statement.init], "mut"))
        || nodes
            .iter()
            .any(|node| ITEMS.iter().any(|item| node.is_ident(item)))
        || holds(nodes, "return")
    {
        return;
    }
    let reads = reads(nodes, &lets);
    let mut bindings = bindings(&lets, nodes.len()).into_iter().peekable();
    let mut parts = Vec::new();
    for statements in ends.chunks(part_len) {
        let &end = statements.last().expect("a non-empty part");
        // A binding of the part is read after it if its name is read after
        // the part and before the binding's scope ends.
        let mut returned = Vec::new();
        while let Some(binding) = bindings.next_if(|binding| binding.from < end) {
            let reads = &reads[binding.name];
            let after = reads.partition_point(|&read| read < end);
            if reads.get(after).is_some_and(|&read| read < binding.to) {
                returned.push(format_ident!("{}", binding.name));
            }
        }
        parts.push((end, returned));
    }
    let mut rest = mem::take(nodes).into_iter();
    let mut start = 0;
    for (end, returned) in parts {
        let statements = Node::stream(rest.by_ref().take(end - start).collect());
        nodes.extend(Node::list(outlined(&statements, &returned)));
        start = end;
    }
    nodes.extend(rest);
}

/// A part [`split_into_parts`] makes: `statements` in a closure that
/// `flowlog_runtime::lite::outline` runs, which returns the bindings of
/// `names` to the statements after it.
fn outlined(statements: &TokenStream, names: &[Ident]) -> TokenStream {
    let returned = match names {
        [] => return quote! { ::flowlog_runtime::lite::outline(|| { #statements }); },
        [name] => quote! { #name },
        names => quote! { (#(#names),*) },
    };
    quote! {
        let #returned = ::flowlog_runtime::lite::outline(|| { #statements #returned });
    }
}

/// A `let` statement of a block: where it starts, where its initializer
/// starts, where its `;` is, and the names it binds.
struct Let {
    start: usize,
    init: usize,
    end: usize,
    names: Vec<String>,
}

/// The `let` statements of `nodes`, a block's statements.
fn lets(nodes: &[Node]) -> Vec<Let> {
    let mut found = Vec::new();
    let mut statement_start = true;
    let mut index = 0;
    while index < nodes.len() {
        let node = &nodes[index];
        if statement_start
            && node.is_ident("let")
            && let Some(end) = (index + 1..nodes.len()).find(|&i| nodes[i].is_punct(';'))
            && let Some(equals) = (index + 1..end).find(|&i| nodes[i].is_punct('='))
        {
            // The pattern ends at its type, if it has one.
            let pattern_end = (index + 1..equals)
                .find(|&i| nodes[i].is_punct(':'))
                .unwrap_or(equals);
            let mut names = Vec::new();
            bound_names(&nodes[index + 1..pattern_end], &mut names);
            found.push(Let {
                start: index,
                init: equals + 1,
                end,
                names,
            });
            index = end + 1;
            continue;
        }
        // An attribute (`#[...]`) keeps the statement start.
        statement_start = node.is_punct(';')
            || matches!(node, Node::Group(Delimiter::Brace, ..))
            || (node.is_punct('#') && statement_start)
            || (matches!(node, Node::Group(Delimiter::Bracket, ..))
                && index > 0
                && nodes[index - 1].is_punct('#'));
        index += 1;
    }
    found
}

/// The names a `let` pattern binds.
fn bound_names(pattern: &[Node], names: &mut Vec<String>) {
    for node in pattern {
        match node {
            Node::Group(_, _, children) => bound_names(children, names),
            Node::Token(TokenTree::Ident(ident)) => {
                let name = ident.to_string();
                if !matches!(name.as_str(), "mut" | "ref" | "_") {
                    names.push(name);
                }
            }
            _ => {}
        }
    }
}

/// A name a `let` statement binds, and its scope: from the statement's
/// `;`, at `from`, through the initializer of the next statement that
/// binds the name again, to that statement's `;`, at `to`, or else to the
/// block's end.
struct Binding<'a> {
    name: &'a str,
    from: usize,
    to: usize,
}

/// The names `lets`, the `let` statements of a block of `len` nodes, bind,
/// in order.
fn bindings(lets: &[Let], len: usize) -> Vec<Binding<'_>> {
    // Walking the statements backward, where the next binding of each name
    // ends.
    let mut next_ends: HashMap<&str, usize> = HashMap::new();
    let mut bindings = Vec::new();
    for statement in lets.iter().rev() {
        for name in statement.names.iter().rev() {
            bindings.push(Binding {
                name,
                from: statement.end,
                to: next_ends.insert(name, statement.end).unwrap_or(len),
            });
        }
    }
    bindings.reverse();
    bindings
}

/// Where the block `nodes` reads each name `lets` binds: the indices, in
/// order, of the statements' nodes that read it as a variable, in nested
/// groups too, outside the patterns of `lets`, which only bind.
fn reads<'a>(nodes: &[Node], lets: &'a [Let]) -> HashMap<&'a str, Vec<usize>> {
    let mut found: HashMap<&str, Vec<usize>> = lets
        .iter()
        .flat_map(|statement| &statement.names)
        .map(|name| (name.as_str(), Vec::new()))
        .collect();
    let mut binds = vec![false; nodes.len()];
    for statement in lets {
        binds[statement.start..statement.init].fill(true);
    }
    for index in (0..nodes.len()).filter(|&index| !binds[index]) {
        for_each_variable(nodes, index, &mut |name| {
            if let Some(reads) = found.get_mut(name.to_string().as_str())
                && reads.last() != Some(&index)
            {
                reads.push(index);
            }
        });
    }
    found
}

/// Calls `read` with each variable `nodes[index]` names, in nested groups
/// too.
fn for_each_variable(nodes: &[Node], index: usize, read: &mut impl FnMut(&Ident)) {
    match &nodes[index] {
        Node::Group(_, _, children) => {
            for child in 0..children.len() {
                for_each_variable(children, child, read);
            }
        }
        Node::Token(TokenTree::Ident(ident)) if is_variable(nodes, index) => read(ident),
        Node::Token(_) => {}
    }
}

/// Returns `true` if `nodes[index]` names a variable: not a field or
/// method after a `.`, a path segment, a name before a `:`, such as a
/// field's in a struct expression, or a macro, which a `!` follows that
/// does not start `!=`.
fn is_variable(nodes: &[Node], index: usize) -> bool {
    let after = |offset: usize| nodes.get(index + offset);
    let member = index >= 1 && nodes[index - 1].is_punct('.');
    let path_segment = index >= 2 && is_separator(nodes, index - 2);
    let named = after(1).is_some_and(|node| node.is_punct(':'));
    let invoked = after(1).is_some_and(|node| node.is_punct('!'))
        && !after(2).is_some_and(|node| node.is_punct('='));
    !(member || path_segment || named || invoked)
}

#[cfg(test)]
mod tests {
    use quote::quote;
    use rstest::rstest;

    use super::*;

    /// Each operator the lite runtime implements moves to its module, in
    /// nested groups too, and every other path stays.
    #[test]
    fn lite_operators_move_to_the_lite_module() {
        let dataflow = quote! {
            let t = ::flowlog_runtime::operators::map(rows.clone(), "Map", |x, t, d| {
                Some((::flowlog_runtime::arith::add(x, 1), t, d))
            });
            let arr = ::flowlog_runtime::operators::arrange_self(t, "Arrange");
        };
        let expected = quote! {
            let t = ::flowlog_runtime::lite::map(rows.clone(), "Map", |x, t, d| {
                Some((::flowlog_runtime::arith::add(x, 1), t, d))
            });
            let arr = ::flowlog_runtime::lite::arrange_self(t, "Arrange");
        };
        assert_eq!(
            rewrite(&dataflow).expect("lite").to_string(),
            expected.to_string()
        );
    }

    /// A dataflow using an operator the lite runtime lacks, or naming timely
    /// or differential dataflow, is rejected, and the error names what it
    /// uses.
    // Cases: the dataflow, the name its error gives.
    #[rstest]
    #[case::aggregate(quote! { ::flowlog_runtime::operators::aggregate(x, "Agg", f) }, "aggregate")]
    #[case::nested(quote! { { ::flowlog_runtime::operators::choice(x) } }, "choice")]
    #[case::a_type(quote! { let m: ::flowlog_runtime::operators::Min<u32>; }, "Min")]
    #[case::timely(quote! { ::flowlog_runtime::timely::progress::Timestamp::minimum() }, "timely")]
    #[case::differential(
        quote! { use ::flowlog_runtime::differential_dataflow::input::Input; },
        "differential_dataflow"
    )]
    fn dataflow_only_paths_are_unsupported(#[case] dataflow: TokenStream, #[case] name: &str) {
        match rewrite(&dataflow) {
            Err(CodegenError::LiteUnsupported(reason)) => {
                assert!(reason.contains(&format!("`{name}`")), "{reason}");
            }
            other => panic!("expected LiteUnsupported, got {other:?}"),
        }
    }

    /// `block` split into parts of two statements.
    fn split_in_twos(block: TokenStream) -> String {
        let mut nodes = Node::list(block);
        split_into_parts(&mut nodes, 2);
        Node::stream(nodes).to_string()
    }

    /// A block of more statements than a part holds splits into parts.
    /// Each returns the bindings in scope that the statements after it
    /// read, in nested groups too: a single one bare.
    // Cases: the block, the block split into parts of two statements.
    #[rstest]
    #[case::later_reads(
        quote! { let a = f(); let b = g(&a); let c = h(a, b); let d = k(&c); out(c, d); },
        quote! {
            let (a, b) = ::flowlog_runtime::lite::outline(|| { let a = f(); let b = g(&a); (a, b) });
            let (c, d) = ::flowlog_runtime::lite::outline(|| { let c = h(a, b); let d = k(&c); (c, d) });
            ::flowlog_runtime::lite::outline(|| { out(c, d); });
        }
    )]
    #[case::not_the_unread(
        quote! { let a = f(); let b = g(&a); let c = h(b); let d = k(c); out(d); },
        quote! {
            let b = ::flowlog_runtime::lite::outline(|| { let a = f(); let b = g(&a); b });
            let d = ::flowlog_runtime::lite::outline(|| { let c = h(b); let d = k(c); d });
            ::flowlog_runtime::lite::outline(|| { out(d); });
        }
    )]
    #[case::read_in_a_closure(
        quote! { let a = f(); let b = g(); let c = h(|x| k(&a, x)); out(b, c); },
        quote! {
            let (a, b) = ::flowlog_runtime::lite::outline(|| { let a = f(); let b = g(); (a, b) });
            ::flowlog_runtime::lite::outline(|| { let c = h(|x| k(&a, x)); out(b, c); });
        }
    )]
    #[case::not_a_field_or_method(
        quote! { let a = f(); let b = g(); let c = x.a(S { a: b.a }); out(c); },
        quote! {
            let b = ::flowlog_runtime::lite::outline(|| { let a = f(); let b = g(); b });
            ::flowlog_runtime::lite::outline(|| { let c = x.a(S { a: b.a }); out(c); });
        }
    )]
    #[case::shadowed(
        quote! { let t = f(); let u = g(&t); let t = h(); let v = k(t, u); out(v); },
        quote! {
            let u = ::flowlog_runtime::lite::outline(|| { let t = f(); let u = g(&t); u });
            let v = ::flowlog_runtime::lite::outline(|| { let t = h(); let v = k(t, u); v });
            ::flowlog_runtime::lite::outline(|| { out(v); });
        }
    )]
    #[case::read_by_its_rebinding(
        quote! { let t = f(); let u = g(); let t = h(t); let v = k(t, u); out(v); },
        quote! {
            let (t, u) = ::flowlog_runtime::lite::outline(|| { let t = f(); let u = g(); (t, u) });
            let v = ::flowlog_runtime::lite::outline(|| { let t = h(t); let v = k(t, u); v });
            ::flowlog_runtime::lite::outline(|| { out(v); });
        }
    )]
    fn a_long_block_splits_into_parts(#[case] block: TokenStream, #[case] expected: TokenStream) {
        assert_eq!(split_in_twos(block), expected.to_string());
    }

    /// A block stays whole when it is short, binds a name `mut`, or holds
    /// an item or a `return`.
    // Cases: the block.
    #[rstest]
    #[case::short(quote! { let a = f(); out(a); })]
    #[case::mutable(quote! { let a = f(); let mut b = g(); b.push(a); out(b); })]
    #[case::an_item(quote! { let a = f(); let b = g(a); const N: usize = 1; out(b, N); })]
    #[case::a_return(quote! { let a = f(); let b = g(a); if b { return; } out(b); })]
    fn a_block_that_cannot_split_stays_whole(#[case] block: TokenStream) {
        assert_eq!(split_in_twos(block.clone()), block.to_string());
    }

    /// A dataflow of more statements than a part holds splits into parts
    /// of `PART_LEN`, after its operators move to the lite module.
    #[test]
    fn a_long_dataflow_splits_into_parts() {
        let names: Vec<Ident> = (0..=PART_LEN).map(|i| format_ident!("t{i}")).collect();
        let dataflow = quote! { #(let #names = ::flowlog_runtime::operators::unit(scope);)* };
        let (first, rest) = names.split_at(PART_LEN);
        let expected = quote! {
            ::flowlog_runtime::lite::outline(|| { #(let #first = ::flowlog_runtime::lite::unit(scope);)* });
            ::flowlog_runtime::lite::outline(|| { #(let #rest = ::flowlog_runtime::lite::unit(scope);)* });
        };
        assert_eq!(
            rewrite(&dataflow).expect("lite").to_string(),
            expected.to_string()
        );
    }
}
