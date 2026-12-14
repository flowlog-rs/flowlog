// Writes each output `OUTPUTS` gives to `output/<name>.csv` from
// `BatchResults::text`, so each must match the file the compiler binary
// writes. Each further call's outcome goes to `output/calls`.

pub mod prog {
    include!(concat!(env!("OUT_DIR"), "/program.rs"));
}

use std::fmt::Write as _;

use prog::BatchEngine;

fn main() {
    let results = BatchEngine::new(1).run().expect("a run");
    std::fs::create_dir_all("output").expect("create output/");
    for output in prog::OUTPUTS {
        let lines = results.text(output.name).expect("the text of an output");
        let file: String = lines.map(|line| format!("{line}\n")).collect();
        std::fs::write(format!("output/{}.csv", output.name), file).expect("write an output");
    }

    let mut calls = String::new();
    // Names `OUTPUTS` gives, in any ASCII case, then names it does not give.
    for relation in ["PIPED", "top", "HOLDS", "fails", "Nope", "Edge", "Sized"] {
        let outcome = match results.text(relation) {
            Ok(lines) => format!("{:?}", lines.collect::<Vec<_>>()),
            Err(error) => error.to_string(),
        };
        writeln!(calls, "{relation}\t{outcome}").expect("write to a String");
    }
    std::fs::write("output/calls", calls).expect("write output/calls");
}
