// Writes what each call to `BatchResults::text` gives to `output/calls`: an
// output's lines, in its field's order, or the error for a name `OUTPUTS`
// does not give. `OUTPUTS` goes to `output/manifest`.

pub mod prog {
    include!(concat!(env!("OUT_DIR"), "/program.rs"));
}

use std::fmt::Write as _;

use prog::BatchEngine;

fn main() {
    let results = BatchEngine::new(1).run().expect("a run");
    let mut calls = String::new();
    // Names `OUTPUTS` gives, in any ASCII case, then names it does not give.
    for relation in ["PIPED", "top", "HOLDS", "fails", "Nope", "Edge", "Sized"] {
        let outcome = match results.text(relation) {
            Ok(lines) => format!("{:?}", lines.collect::<Vec<_>>()),
            Err(error) => error.to_string(),
        };
        writeln!(calls, "{relation}\t{outcome}").expect("write to a String");
    }
    std::fs::create_dir_all("output").expect("create output/");
    std::fs::write("output/calls", calls).expect("write output/calls");
    std::fs::write("output/manifest", format!("{:?}\n", prog::OUTPUTS))
        .expect("write output/manifest");
}
