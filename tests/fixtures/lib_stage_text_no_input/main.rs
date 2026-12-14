// Drives `stage_text` through the engine program.dl generates: the call's
// outcome goes to `output/calls`, and `Word`'s rows to `output/Word.csv`.

pub mod prog {
    include!(concat!(env!("OUT_DIR"), "/program.rs"));
}

use prog::BatchEngine;

fn main() {
    let mut engine = BatchEngine::new(1);
    engine.insert_text(vec![("typed".to_owned(),)]);
    let outcome = match engine.stage_text("Text", "staged") {
        Ok(()) => "staged".to_owned(),
        Err(error) => error.to_string(),
    };
    std::fs::create_dir_all("output").expect("create output/");
    std::fs::write("output/calls", format!("Text\t\"staged\"\t{outcome}\n"))
        .expect("write output/calls");

    let results = engine.run().expect("a run over the program's fact");
    let words: String = results
        .word
        .iter()
        .map(|(word,)| format!("{word}\n"))
        .collect();
    std::fs::write("output/Word.csv", words).expect("write output/Word.csv");
}
