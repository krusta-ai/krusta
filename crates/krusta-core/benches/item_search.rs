//! Cost of dataset item search (`ItemFilter::matches`), which every backend runs over
//! the items it reads: a search that matches nothing scans every string of every item.
//!
//! - `no_match`: 10 000 items with a few short strings each, and a short needle, through
//!   `ItemFilter::matches` (the needle prepared per item).
//! - `no_match_prepared`: the same search through one `ItemFilter::matcher`, as the stores
//!   run it.
//! - `long_value`: one item holding a 900 kB string, and a short needle.
//! - `worst_case`: one 900 kB string of `a`, and the longest needle (`a` x 199, then `b`).
//!
//! Run with `cargo bench -p krusta-core --bench item_search`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    reason = "benchmark code: a failure should stop the run, and nothing here is public API"
)]

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use krusta_core::dataset::{DatasetItem, DatasetVersion, ItemFilter, MAX_SEARCH_CHARS, NewItem};
use krusta_core::id::{DatasetId, DatasetItemId};
use krusta_core::time::Timestamp;
use serde_json::{Value, json};

fn item(input: Value) -> DatasetItem {
    DatasetItem::from_new(
        NewItem::new(input).with_ground_truth(json!({"answer": "Reset it from Settings."})),
        DatasetItemId::generate(),
        DatasetId::generate(),
        DatasetVersion::FIRST,
        Timestamp(0),
    )
    .unwrap()
}

fn search(c: &mut Criterion) {
    let items: Vec<DatasetItem> = (0..10_000)
        .map(|n| item(json!({"question": format!("How do I Reset Order {n}?"), "tags": ["Billing", "EU"]})))
        .collect();
    let filter = ItemFilter::text("refund window");
    c.bench_function("no_match", |b| {
        b.iter(|| {
            items
                .iter()
                .filter(|i| filter.matches(black_box(i)))
                .count()
        });
    });
    c.bench_function("no_match_prepared", |b| {
        b.iter(|| {
            let mut matcher = filter.matcher();
            items
                .iter()
                .filter(|i| matcher.matches(black_box(i)))
                .count()
        });
    });

    let long = item(json!("Lorem Ipsum Dolor ".repeat(50_000)));
    c.bench_function("long_value", |b| {
        b.iter(|| filter.matches(black_box(&long)));
    });

    let worst = item(json!("a".repeat(900_000)));
    let needle = format!("{}b", "a".repeat(MAX_SEARCH_CHARS - 1));
    let worst_filter = ItemFilter::text(needle);
    c.bench_function("worst_case", |b| {
        b.iter(|| worst_filter.matches(black_box(&worst)));
    });
}

criterion_group!(benches, search);
criterion_main!(benches);
