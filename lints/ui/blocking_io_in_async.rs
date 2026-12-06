// Blocking standard-library I/O runs on the async task only inside `async fn` and `async`
// blocks; closures (what `spawn_blocking` takes) and plain functions are fine.

use std::path::Path;
use std::time::Duration;

/// Stands in for `tokio::task::spawn_blocking`.
fn spawn_blocking<T>(work: impl FnOnce() -> T) -> T {
    work()
}

async fn read_in_async_fn(path: &Path) -> std::io::Result<String> {
    std::fs::read_to_string(path)
}

async fn open_and_sleep(path: &Path) {
    let _file = std::fs::File::open(path);
    std::thread::sleep(Duration::from_millis(1));
}

async fn connect() {
    let _stream = std::net::TcpStream::connect("127.0.0.1:1");
}

fn async_block(path: &'static Path) -> impl Future<Output = bool> {
    async move { path.exists() && std::fs::metadata(path).is_ok() }
}

async fn in_spawn_blocking(path: &Path) -> std::io::Result<String> {
    let path = path.to_path_buf();
    spawn_blocking(move || std::fs::read_to_string(path))
}

fn sync_fn(path: &Path) -> std::io::Result<String> {
    std::fs::read_to_string(path)
}

async fn not_blocking(path: &Path, addr: std::net::SocketAddr) -> bool {
    let _ = std::fs::Permissions::readonly;
    path.extension().is_some() && addr.port() > 0
}

fn main() {
    let _ = (
        read_in_async_fn(Path::new("a")),
        open_and_sleep(Path::new("a")),
        connect(),
        async_block(Path::new("a")),
        in_spawn_blocking(Path::new("a")),
        sync_fn(Path::new("a")),
        not_blocking(Path::new("a"), std::net::SocketAddr::from(([127, 0, 0, 1], 1))),
    );
}
