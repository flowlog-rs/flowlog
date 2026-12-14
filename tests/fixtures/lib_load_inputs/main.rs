// Runs two engines program.dl generates, each on 4 workers with the edge
// `2 -> 3` staged: one also loads `data/`, whose `Edge.csv` holds `1 -> 2`
// and `3 -> 4`, and one does not. Their `Reach` rows go to
// `output/Reach.csv` and `output/Reach_staged.csv`.

pub mod prog {
    include!(concat!(env!("OUT_DIR"), "/program.rs"));
}

use prog::BatchEngine;

fn main() {
    std::fs::create_dir_all("output").expect("create output/");

    let mut engine = BatchEngine::new(4);
    engine.insert_edge(vec![(2, 3)]);
    engine.load_inputs("data");
    write_reach(engine, "output/Reach.csv");

    let mut engine = BatchEngine::new(4);
    engine.insert_edge(vec![(2, 3)]);
    write_reach(engine, "output/Reach_staged.csv");
}

/// Runs `engine` and writes its `Reach` rows to `path`.
fn write_reach(engine: BatchEngine, path: &str) {
    let rows: String = engine
        .run()
        .expect("a run")
        .reach
        .iter()
        .map(|(src, dst)| format!("{src}\t{dst}\n"))
        .collect();
    std::fs::write(path, rows).expect("write a `Reach` file");
}
