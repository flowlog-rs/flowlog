// Drives `stage_text` through the engine program.dl generates: each call's
// outcome goes to `output/calls`, and the rows staged reach
// `output/Pair.csv` and `output/Word.csv`. `INPUTS` and `OUTPUTS` go to
// `output/manifest`.

pub mod prog {
    include!(concat!(env!("OUT_DIR"), "/program.rs"));
}

use std::fmt::Write as _;

use prog::BatchEngine;

fn main() {
    let mut engine = BatchEngine::new(1);
    engine.insert_text(vec![("typed".to_owned(),)]);

    let mut calls = String::new();
    for (relation, text) in [
        // Names `INPUTS` gives, in any ASCII case.
        ("Edge", "1\t2"),
        ("EDGE", "2\t3"),
        ("text", "staged"),
        // Names it does not give.
        ("Nope", "1"),
        ("Unused", "1"),
        ("Known", "5\t6"),
        // Text that is not a row of the relation.
        ("Edge", "x\t4"),
        ("Text", "refused\n"),
    ] {
        let outcome = match engine.stage_text(relation, text) {
            Ok(()) => "staged".to_owned(),
            Err(error) => error.to_string(),
        };
        writeln!(calls, "{relation}\t{text:?}\t{outcome}").expect("write to a String");
    }
    std::fs::create_dir_all("output").expect("create output/");
    std::fs::write("output/calls", calls).expect("write output/calls");

    // One line per constant: the harness sorts lines, not a line's items.
    let manifest = format!("{:?}\n{:?}\n", prog::INPUTS, prog::OUTPUTS);
    std::fs::write("output/manifest", manifest).expect("write output/manifest");

    let results = engine.run().expect("a run over the staged rows");
    let pairs: String = results
        .pair
        .iter()
        .map(|(src, dst)| format!("{src}\t{dst}\n"))
        .collect();
    std::fs::write("output/Pair.csv", pairs).expect("write output/Pair.csv");
    let words: String = results
        .word
        .iter()
        .map(|(word,)| format!("{word}\n"))
        .collect();
    std::fs::write("output/Word.csv", words).expect("write output/Word.csv");
}
