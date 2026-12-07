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
extern crate rustc_middle;
extern crate rustc_session;
extern crate rustc_span;

use clippy_utils::diagnostics::span_lint_and_help;
use clippy_utils::ty::implements_trait;
use rustc_hir::def::{DefKind, Res};
use rustc_hir::def_id::{DefId, LocalDefId};
use rustc_hir::{
    CoroutineDesugaring, CoroutineKind, Expr, ExprKind, GenericParamKind, Item, ItemKind, Node,
};
use rustc_lint::{LateContext, LateLintPass};
use rustc_middle::ty::TypeckResults;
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
    /// Flags calls to blocking standard-library I/O (`std::fs` functions and `File`, the
    /// filesystem methods of `Path` and `PathBuf` such as `exists` and `metadata`,
    /// `std::thread::sleep`, `std::net` connects, binds, accepts, sends, receives and DNS
    /// lookups) whose code runs on the async task: inside an `async fn` or an `async` block,
    /// including closures defined there (`paths.iter().map(|p| std::fs::read(p))`). A
    /// closure passed straight to a blocking-work API (`spawn_blocking`, `block_in_place`,
    /// `std::thread::spawn`, also through a block) runs off the task and is not flagged.
    ///
    /// ### Why is this bad?
    ///
    /// A blocking call holds a runtime worker thread until it returns, so every other task
    /// on that thread waits (AGENTS.md rule 13).
    ///
    /// ### Known problems
    ///
    /// It sees direct calls only: blocking I/O behind a helper function or a function
    /// pointer, a trait method such as `std::io::Read::read` on a file, a `Drop`,
    /// `std::process` calls and platform extensions (`std::os::unix::fs`) are not found.
    ///
    /// Any closure defined in async code counts as running there, unless it is passed
    /// straight to `spawn_blocking`, `block_in_place` or `std::thread::spawn`. A closure
    /// first stored in a variable, kept as a callback for sync code, or given to another
    /// pool (`rayon::spawn`) is flagged: write it inline in the `spawn_blocking` call, or
    /// add an exception.
    ///
    /// ### Exceptions
    ///
    /// The lint is unknown to plain builds, so an exception names the dylint library:
    /// `#[cfg_attr(dylint_lib = "krusta_lints", expect(blocking_io_in_async, reason = "..."))]`.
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
    "std::fs::DirBuilder::create",
    "std::fs::DirEntry::metadata",
    "std::fs::DirEntry::file_type",
    "std::path::Path::exists",
    "std::path::Path::try_exists",
    "std::path::Path::is_file",
    "std::path::Path::is_dir",
    "std::path::Path::is_symlink",
    "std::path::Path::metadata",
    "std::path::Path::symlink_metadata",
    "std::path::Path::canonicalize",
    "std::path::Path::read_link",
    "std::path::Path::read_dir",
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
/// (`std::fs::read`, ...) or an associated function of `std::fs::File` other than
/// `options` (`open`, `sync_all`, ...). Plain data such as `std::net::SocketAddr` or
/// `std::fs::Metadata` does not block.
fn is_blocking(path: &str) -> bool {
    let free_fs_fn = path.strip_prefix("std::fs::").is_some_and(|rest| {
        !rest.contains("::") && rest.starts_with(|c: char| c.is_ascii_lowercase())
    });
    let file_fn = path
        .strip_prefix("std::fs::File::")
        .is_some_and(|name| name != "options");
    BLOCKING.contains(&path) || free_fs_fn || file_fn
}

/// Whether a call hands its closure to code that runs it off the async task.
fn is_offloader(path: &str) -> bool {
    path.ends_with("::spawn_blocking")
        || path.ends_with("::block_in_place")
        || (path.starts_with("std::thread::")
            && (path.ends_with("::spawn") || path.ends_with("::spawn_scoped")))
}

impl<'tcx> LateLintPass<'tcx> for BlockingIoInAsync {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        if !matches!(expr.kind, ExprKind::Call(..) | ExprKind::MethodCall(..))
            || !runs_on_async_task(cx, cx.tcx.hir_enclosing_body_owner(expr.hir_id))
        {
            return;
        }
        let Some(callee) = called_fn(cx.typeck_results(), expr) else {
            return;
        };
        let path = cx.tcx.def_path_str(callee);
        if !is_blocking(&path) {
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

/// Whether code in the body of `owner` runs on an async task: `owner` is an `async fn` or
/// `async` block, or a closure inside one that is not handed to an offloader such as
/// `spawn_blocking`.
fn runs_on_async_task(cx: &LateContext<'_>, mut owner: LocalDefId) -> bool {
    loop {
        match cx.tcx.coroutine_kind(owner) {
            Some(CoroutineKind::Desugared(CoroutineDesugaring::Async, _)) => return true,
            Some(_) => return false,
            None if cx.tcx.def_kind(owner) != DefKind::Closure => return false,
            None => {}
        }
        let closure = cx.tcx.local_def_id_to_hir_id(owner);
        let outer = cx.tcx.hir_enclosing_body_owner(closure);
        // `spawn_blocking({ let p = p.clone(); move || .. })`: step out of blocks whose
        // value is the closure to reach the call it is passed to.
        let mut argument = closure;
        let mut parent = cx.tcx.parent_hir_node(argument);
        while let Node::Block(block) = parent
            && block.expr.is_some_and(|tail| tail.hir_id == argument)
            && let Node::Expr(block_expr) = cx.tcx.parent_hir_node(block.hir_id)
        {
            argument = block_expr.hir_id;
            parent = cx.tcx.parent_hir_node(argument);
        }
        if let Node::Expr(call) = parent
            && let Some(callee) = called_fn(cx.tcx.typeck(outer), call)
            && is_offloader(&cx.tcx.def_path_str(callee))
        {
            return false;
        }
        owner = outer;
    }
}

/// The function or method a call expression calls, if it is a known item.
fn called_fn(typeck: &TypeckResults<'_>, expr: &Expr<'_>) -> Option<DefId> {
    match expr.kind {
        ExprKind::Call(callee, _) => match callee.kind {
            ExprKind::Path(ref qpath) => match typeck.qpath_res(qpath, callee.hir_id) {
                Res::Def(DefKind::Fn | DefKind::AssocFn, def_id) => Some(def_id),
                _ => None,
            },
            _ => None,
        },
        ExprKind::MethodCall(..) => typeck.type_dependent_def_id(expr.hir_id),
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
    /// Types with type parameters are skipped: whether they are `Send + Sync` depends on
    /// their type arguments. Lifetime and const parameters are checked. A type that is
    /// public but not nameable (returned by a `pub fn` from a private module) is not
    /// checked.
    ///
    /// ### Exceptions
    ///
    /// `#[cfg_attr(dylint_lib = "krusta_lints", expect(public_type_not_send_sync, reason = "..."))]`.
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
        let has_type_params = generics
            .params
            .iter()
            .any(|param| matches!(param.kind, GenericParamKind::Type { .. }));
        if has_type_params || !cx.effective_visibilities.is_exported(def_id) {
            return;
        }
        let ty = cx
            .tcx
            .type_of(def_id)
            .instantiate_identity()
            .skip_norm_wip();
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
    dylint_testing::ui::Test::src_base(
        env!("CARGO_PKG_NAME"),
        concat!(env!("CARGO_MANIFEST_DIR"), "/ui"),
    )
    .rustc_flags(["--edition=2024"])
    .run();
}
