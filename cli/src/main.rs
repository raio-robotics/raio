//! The `raio` command; see the `raio_cli` library.

fn main() {
    std::process::exit(raio_cli::main(std::env::args_os()));
}
