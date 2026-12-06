//! Krusta's own lints, run with [dylint](https://github.com/trailofbits/dylint) by
//! `cargo xtask quality` (the `lints` check). They check rules from `AGENTS.md` that clippy
//! cannot:
//!
//! - [`BLOCKING_IO_IN_ASYNC`] (rule 13): no blocking standard-library I/O in async code.
//! - [`PUBLIC_TYPE_NOT_SEND_SYNC`] (rule 12): exported types are `Send + Sync`, builders
//!   at least `Send`.

#![feature(rustc_private)]
#![warn(unused_extern_crates)]

extern crate rustc_hir;
extern crate rustc_lint;
extern crate rustc_session;
extern crate rustc_span;

use clippy_utils::diagnostics::span_lint_and_help;
use clippy_utils::ty::implements_trait;
use rustc_hir::def::{DefKind, Res};
use rustc_hir::def_id::DefId;
use rustc_hir::{CoroutineDesugaring, CoroutineKind, Expr, ExprKind, Item, ItemKind};
use rustc_lint::{LateContext, LateLintPass};
use rustc_session::{declare_lint, declare_lint_pass};
use rustc_span::sym;

dylint_linting::dylint_library!();

/// Registers the lints with the compiler. Called by dylint.
#[unsafe(no_mangle)]
pub fn register_lints(sess: &rustc_session::Session, lint_store: &mut rustc_lint::LintStore) {
    dylint_linting::init_config(sess);
    lint_store.register_lints(&[BLOCKING_IO_IN_ASYNC, PUBLIC_TYPE_NOT_SEND_SYNC]);
    lint_store.register_late_lint_pass(Box::new(|_| Box::new(BlockingIoInAsync)));
    lint_store.register_late_lint_pass(Box::new(|_| Box::new(PublicTypeNotSendSync)));
}

declare_lint! {
    /// ### What it does
    ///
    /// Flags calls to blocking standard-library I/O (`std::fs` functions and `File`,
    /// `std::thread::sleep`, `std::net` connects, binds, accepts, sends, receives and DNS
    /// lookups) whose code runs on the async task: inside an `async fn` or an `async` block. A closure is its own body, so the usual fix, a closure passed to
    /// `tokio::task::spawn_blocking`, is not flagged.
    ///
    /// ### Why is this bad?
    ///
    /// A blocking call holds a runtime worker thread until it returns, so every other task
    /// on that thread waits (AGENTS.md rule 13).
    ///
    /// ### Known problems
    ///
    /// It sees direct calls only: blocking I/O behind a helper function, a trait method
    /// such as `std::io::Read::read` on a file, or a `Drop` is not found.
    ///
    /// ### Example
    ///
    /// ```rust,ignore
    /// async fn load(path: &Path) -> std::io::Result<String> {
    ///     std::fs::read_to_string(path)
    /// }
    /// ```
    ///
    /// Use instead:
    ///
    /// ```rust,ignore
    /// async fn load(path: PathBuf) -> std::io::Result<String> {
    ///     tokio::task::spawn_blocking(move || std::fs::read_to_string(path)).await?
    /// }
    /// ```
    pub BLOCKING_IO_IN_ASYNC,
    Warn,
    "blocking standard-library I/O inside async code"
}

declare_lint_pass!(BlockingIoInAsync => [BLOCKING_IO_IN_ASYNC]);

/// Blocking standard-library items, as `def_path_str` prints them. Every free function of
/// `std::fs` blocks too (see [`is_blocking`]).
const BLOCKING: &[&str] = &[
    "std::thread::sleep",
    "std::thread::sleep_until",
    "std::fs::OpenOptions::open",
    "std::fs::DirEntry::metadata",
    "std::fs::DirEntry::file_type",
    "std::net::TcpStream::connect",
    "std::net::TcpStream::connect_timeout",
    "std::net::TcpListener::bind",
    "std::net::TcpListener::accept",
    "std::net::TcpListener::incoming",
    "std::net::UdpSocket::bind",
    "std::net::UdpSocket::connect",
    "std::net::UdpSocket::recv",
    "std::net::UdpSocket::recv_from",
    "std::net::UdpSocket::send",
    "std::net::UdpSocket::send_to",
    "std::net::ToSocketAddrs::to_socket_addrs",
];

/// Whether the item at `path` blocks: one of [`BLOCKING`], a free function of `std::fs`
/// (`std::fs::read`, ...) or an associated function of `std::fs::File` (`open`,
/// `sync_all`, ...). Plain data such as `std::net::SocketAddr` or `std::fs::Metadata` does
/// not block.
fn is_blocking(path: &str) -> bool {
    BLOCKING.contains(&path)
        || path
            .strip_prefix("std::fs::")
            .is_some_and(|rest| !rest.contains("::") && rest.starts_with(|c: char| c.is_ascii_lowercase()))
        || path.starts_with("std::fs::File::")
}

impl<'tcx> LateLintPass<'tcx> for BlockingIoInAsync {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        let Some(callee) = called_fn(cx, expr) else {
            return;
        };
        let path = cx.tcx.def_path_str(callee);
        if !is_blocking(&path) {
            return;
        }
        let owner = cx.tcx.hir_enclosing_body_owner(expr.hir_id);
        if !matches!(
            cx.tcx.coroutine_kind(owner),
            Some(CoroutineKind::Desugared(CoroutineDesugaring::Async, _))
        ) {
            return;
        }
        span_lint_and_help(
            cx,
            BLOCKING_IO_IN_ASYNC,
            expr.span,
            format!("`{path}` blocks the async runtime"),
            None,
            "move it into `tokio::task::spawn_blocking`, or use the `tokio` equivalent",
        );
    }
}

/// The function or method a call expression calls, if it is a known item.
fn called_fn(cx: &LateContext<'_>, expr: &Expr<'_>) -> Option<DefId> {
    match expr.kind {
        ExprKind::Call(callee, _) => match callee.kind {
            ExprKind::Path(ref qpath) => match cx.qpath_res(qpath, callee.hir_id) {
                Res::Def(DefKind::Fn | DefKind::AssocFn, def_id) => Some(def_id),
                _ => None,
            },
            _ => None,
        },
        ExprKind::MethodCall(..) => cx.typeck_results().type_dependent_def_id(expr.hir_id),
        _ => None,
    }
}

declare_lint! {
    /// ### What it does
    ///
    /// Flags an exported struct, enum or union that is not `Send + Sync`. A type whose
    /// name ends in `Builder` only needs `Send`: it is moved, never shared.
    ///
    /// ### Why is this bad?
    ///
    /// Krusta's handles are shared across tasks and threads (`Arc`, `tokio::spawn`).
    /// A public type that is not `Send + Sync` cannot be, and adding the bound later is a
    /// breaking change for users (AGENTS.md rule 12).
    ///
    /// ### Known problems
    ///
    /// Generic types are skipped: whether they are `Send + Sync` depends on their type
    /// arguments.
    ///
    /// ### Example
    ///
    /// ```rust,ignore
    /// pub struct Cache {
    ///     entries: std::rc::Rc<Vec<String>>,
    /// }
    /// ```
    ///
    /// Use instead:
    ///
    /// ```rust,ignore
    /// pub struct Cache {
    ///     entries: std::sync::Arc<Vec<String>>,
    /// }
    /// ```
    pub PUBLIC_TYPE_NOT_SEND_SYNC,
    Warn,
    "exported type that is not `Send + Sync`"
}

declare_lint_pass!(PublicTypeNotSendSync => [PUBLIC_TYPE_NOT_SEND_SYNC]);

impl<'tcx> LateLintPass<'tcx> for PublicTypeNotSendSync {
    fn check_item(&mut self, cx: &LateContext<'tcx>, item: &'tcx Item<'tcx>) {
        let (ItemKind::Struct(ident, generics, _)
        | ItemKind::Enum(ident, generics, _)
        | ItemKind::Union(ident, generics, _)) = item.kind
        else {
            return;
        };
        let def_id = item.owner_id.def_id;
        if !generics.params.is_empty() || !cx.effective_visibilities.is_exported(def_id) {
            return;
        }
        let ty = cx.tcx.type_of(def_id).instantiate_identity().skip_norm_wip();
        let implements = |name| {
            cx.tcx
                .get_diagnostic_item(name)
                .is_some_and(|trait_id| implements_trait(cx, ty, trait_id, &[]))
        };
        let builder = ident.as_str().ends_with("Builder");
        let missing = match (implements(sym::Send), builder || implements(sym::Sync)) {
            (true, true) => return,
            (false, true) => "Send",
            (true, false) => "Sync",
            (false, false) => "Send + Sync",
        };
        span_lint_and_help(
            cx,
            PUBLIC_TYPE_NOT_SEND_SYNC,
            ident.span,
            format!("public type `{ident}` is not {missing}"),
            None,
            "use `Arc`, `Mutex` or atomics instead of `Rc`, `RefCell`, `Cell` or raw pointers",
        );
    }
}

#[test]
fn ui() {
    dylint_testing::ui::Test::src_base(env!("CARGO_PKG_NAME"), concat!(env!("CARGO_MANIFEST_DIR"), "/ui"))
        .rustc_flags(["--edition=2024"])
        .run();
}
