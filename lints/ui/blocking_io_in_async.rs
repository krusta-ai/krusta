// Blocking standard-library I/O is flagged when it runs on the async task: in an `async fn`,
// an `async` block or closure, or a plain closure called there. Closures handed to a
// blocking-work API and plain functions are fine.

use std::net::ToSocketAddrs;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Stands in for `tokio::task`.
mod task {
    pub fn spawn_blocking<T>(work: impl FnOnce() -> T) -> T {
        work()
    }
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

async fn method_calls(file: std::fs::File, dir: PathBuf) {
    let _ = file.sync_all();
    let _ = dir.is_dir() && dir.canonicalize().is_ok();
    let _ = "localhost:80".to_socket_addrs();
}

async fn closure_called_inline(paths: Vec<PathBuf>) -> Vec<std::io::Result<String>> {
    paths.iter().map(|path| std::fs::read_to_string(path)).collect()
}

fn async_closure() -> impl AsyncFn() -> bool {
    async || std::fs::metadata("a").is_ok()
}

trait Store {
    async fn load(&self) -> std::io::Result<Vec<u8>>;
}

struct FileStore;

impl Store for FileStore {
    async fn load(&self) -> std::io::Result<Vec<u8>> {
        std::fs::read("store")
    }
}

async fn in_spawn_blocking(path: &Path) -> std::io::Result<String> {
    let path = path.to_path_buf();
    task::spawn_blocking(move || std::fs::read_to_string(path))
}

async fn in_spawn_blocking_block(path: &Path) -> std::io::Result<String> {
    task::spawn_blocking({
        let path = path.to_path_buf();
        move || std::fs::read_to_string(path)
    })
}

// Known limit: a closure stored before it is passed is flagged. Write it inline instead.
async fn stored_then_passed(path: PathBuf) -> std::io::Result<Vec<u8>> {
    let job = move || std::fs::read(path);
    task::spawn_blocking(job)
}

async fn in_thread(path: PathBuf) {
    let _ = std::thread::spawn(move || std::fs::read(path));
}

fn sync_fn(path: &Path) -> std::io::Result<String> {
    std::fs::read_to_string(path)
}

async fn not_blocking(path: &Path, addr: std::net::SocketAddr, meta: std::fs::Metadata) -> bool {
    let _options = std::fs::File::options();
    path.extension().is_some() && addr.port() > 0 && meta.permissions().readonly()
}

fn main() {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
    let _ = (
        read_in_async_fn(Path::new("a")),
        open_and_sleep(Path::new("a")),
        connect(),
        async_block(Path::new("a")),
        closure_called_inline(Vec::new()),
        async_closure(),
        FileStore.load(),
        in_spawn_blocking(Path::new("a")),
        in_spawn_blocking_block(Path::new("a")),
        stored_then_passed(PathBuf::new()),
        in_thread(PathBuf::new()),
        sync_fn(Path::new("a")),
    );
    let _ = not_blocking;
    let _ = method_calls;
}
