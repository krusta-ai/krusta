//! Rebuilds the crate when a package migration changes: `laravel::db::migrations!` embeds
//! the files of `database/migrations` at compile time.

fn main() {
    println!("cargo::rerun-if-changed=database/migrations");
}
