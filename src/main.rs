#[allow(dead_code)]
mod app;
mod distinct_count;
mod fibonacci;
#[allow(dead_code)]
mod graph;
#[allow(dead_code)]
mod scheduler;
#[allow(dead_code)]
mod summary;
mod transitive_closure;
#[allow(dead_code)]
mod types;

fn main() {
    env_logger::init();
    distinct_count::distinct_count_example();
    fibonacci::fibonacci_example();
    transitive_closure::transitive_closure_example();
}
