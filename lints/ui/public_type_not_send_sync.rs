// Exported types must be `Send + Sync`; a `...Builder` only `Send`. Private types and
// types with type parameters are not checked; lifetime and const parameters are.

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

pub struct Shared {
    pub names: Arc<Vec<String>>,
}

pub struct UsesRc {
    pub names: Rc<Vec<String>>,
}

pub enum UsesCell {
    Count(Cell<u32>),
}

pub struct ClientBuilder {
    pub retries: Cell<u32>,
}

pub struct ServerBuilder {
    pub names: Rc<Vec<String>>,
}

pub struct Generic<T> {
    pub value: T,
}

pub struct Borrowed<'a> {
    pub count: &'a Cell<u32>,
}

pub struct Buffer<const N: usize> {
    pub bytes: Rc<[u8; N]>,
}

struct Private {
    _names: Rc<Vec<String>>,
}

// Exported through a `pub use`, so it is checked.
mod inner {
    pub struct ReexportedOnly {
        pub names: std::rc::Rc<Vec<String>>,
    }
}

pub use inner::ReexportedOnly;

fn main() {
    let _ = Private { _names: Rc::default() };
}
