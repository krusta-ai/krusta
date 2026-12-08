//! Listing pages that leave out what the caller may not see (RFC 0006, "Listing pages").
//!
//! A store pages by its own opaque cursor, and the server only learns afterwards which
//! items of a page the caller may see. [`fill`] keeps reading until the page holds
//! `limit` visible items or the store has no more, and returns a cursor only when it
//! continues right after the last item returned: a cursor never refers to an item the
//! caller was not given, and a page is short only when it is the last one.

use async_trait::async_trait;
use krusta_core::page::{MAX_PAGE_SIZE, Page, PageRequest};
use krusta_core::{Error, ErrorCode, Result};

/// Items read per store page while filling a page, at least the page's `limit`: a caller
/// who sees few of the items does not cost one store round trip per hidden item.
const READ_BATCH: u32 = 100;

/// One listing: how to read a page of the store, and which items the caller may see.
#[async_trait]
pub(crate) trait Listing: Sync {
    /// What the listing returns.
    type Item: Send;

    /// Reads one page of the store, as the store pages (opaque cursor, at most
    /// `page.limit` items). Its `next_cursor` continues right after the last item it
    /// returns, as [`Page::next_cursor`] requires; [`fill`] relies on that.
    async fn read(&self, page: &PageRequest) -> Result<Page<Self::Item>>;

    /// Whether the caller may see `item`.
    async fn visible(&self, item: &Self::Item) -> Result<bool>;
}

/// The page of `listing` that starts at `request.cursor` and holds `request.limit` items
/// the caller may see, or fewer when the store has no more.
///
/// The first store page read holds `limit` items, later ones [`READ_BATCH`] (or `limit`,
/// if larger), so a caller who sees every item costs one read. When a
/// store page holds more visible items than needed, the same position is read again with
/// a `limit` that ends on the last item needed, so the store's own cursor is the one
/// returned and stays opaque here. The caller bounds the whole call with a
/// timeout: a store that never runs out of items the caller may not see keeps it reading.
///
/// `backend` when the store answers more items than asked for, which would put the
/// cursor after an item left out of the page; `invalid_input` for a `limit` of 0.
pub(crate) async fn fill<L: Listing + ?Sized>(
    listing: &L,
    request: &PageRequest,
) -> Result<Page<L::Item>> {
    fill_in(listing, request, READ_BATCH).await
}

/// [`fill`], reading store pages of `batch` items (or `limit`, if larger, and at most
/// [`MAX_PAGE_SIZE`]).
async fn fill_in<L: Listing + ?Sized>(
    listing: &L,
    request: &PageRequest,
    batch: u32,
) -> Result<Page<L::Item>> {
    let batch = batch.max(request.limit).min(MAX_PAGE_SIZE);
    let limit = usize::try_from(request.limit)
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or_else(|| Error::invalid_input("`limit` must be at least 1"))?;
    let mut items: Vec<L::Item> = Vec::with_capacity(limit);
    let mut cursor = request.cursor.clone();
    // The first read asks for `limit` only: when the caller sees every item, as an owner
    // or with authentication off, one read fills the page. Later reads take a batch.
    let mut want = request.limit;
    loop {
        let asked = PageRequest {
            limit: want,
            cursor: cursor.clone(),
        };
        let Page {
            items: read,
            next_cursor,
        } = listing.read(&asked).await?;
        let read_len = read.len();
        if read_len > usize::try_from(want).unwrap_or(usize::MAX) {
            return Err(Error::new(
                ErrorCode::Backend,
                format!("the store answered {read_len} items for a page of {want}"),
            ));
        }
        let needed = limit - items.len();
        let mut kept = Vec::new();
        let mut last = None;
        for (index, item) in read.into_iter().enumerate() {
            if listing.visible(&item).await? {
                kept.push(item);
                if kept.len() == needed {
                    last = Some(index);
                    break;
                }
            }
        }
        match last {
            // More visible items than needed: read the same position again, ending on
            // the last item needed, so the store's cursor follows it.
            Some(index) if index + 1 < read_len => {
                want = u32::try_from(index + 1).map_err(|err| {
                    Error::internal("a page position does not fit in u32").with_source(err)
                })?;
            }
            // The page is full and the store's cursor follows its last item.
            Some(_) => {
                items.extend(kept);
                return Ok(Page { items, next_cursor });
            }
            None => {
                items.extend(kept);
                match next_cursor {
                    Some(next) => {
                        cursor = Some(next);
                        want = batch;
                    }
                    None => {
                        return Ok(Page {
                            items,
                            next_cursor: None,
                        });
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// A store of numbers paged by the index of the next one, where the caller sees only
    /// the even ones. Records every page it was asked for.
    struct Evens {
        numbers: Vec<u32>,
        asked: Mutex<Vec<(u32, Option<String>)>>,
        overfill: bool,
    }

    impl Evens {
        fn new(numbers: impl IntoIterator<Item = u32>) -> Self {
            Self {
                numbers: numbers.into_iter().collect(),
                asked: Mutex::new(Vec::new()),
                overfill: false,
            }
        }
    }

    #[async_trait]
    impl Listing for Evens {
        type Item = u32;

        async fn read(&self, page: &PageRequest) -> Result<Page<u32>> {
            self.asked
                .lock()
                .unwrap()
                .push((page.limit, page.cursor.clone()));
            let start: usize = page.cursor.as_deref().map_or(0, |c| c.parse().unwrap());
            let take = page.limit as usize + usize::from(self.overfill);
            let end = (start + take).min(self.numbers.len());
            let items = self.numbers[start..end].to_vec();
            let next_cursor = (end < self.numbers.len()).then(|| end.to_string());
            Ok(Page { items, next_cursor })
        }

        async fn visible(&self, item: &u32) -> Result<bool> {
            Ok(item.is_multiple_of(2))
        }
    }

    fn first(limit: u32) -> PageRequest {
        PageRequest::first(limit)
    }

    /// Pages through `store` with `limit`, checking every cursor follows a returned item.
    async fn all_pages(store: &Evens, limit: u32) -> Vec<Vec<u32>> {
        all_pages_in(store, limit, 0).await
    }

    /// [`all_pages`], reading store pages of `batch` items.
    async fn all_pages_in(store: &Evens, limit: u32, batch: u32) -> Vec<Vec<u32>> {
        let mut pages = Vec::new();
        let mut request = first(limit);
        loop {
            let page = fill_in(store, &request, batch).await.unwrap();
            if let Some(cursor) = &page.next_cursor {
                // The cursor is the index right after the last item returned.
                let last = *page.items.last().expect("a cursor follows an item");
                let after: usize = cursor.parse().unwrap();
                assert_eq!(store.numbers[after - 1], last, "cursor {cursor}");
                assert_eq!(
                    page.items.len(),
                    limit as usize,
                    "only the last page is short"
                );
            }
            pages.push(page.items);
            match page.next_cursor {
                Some(cursor) => {
                    request = PageRequest {
                        limit,
                        cursor: Some(cursor),
                    }
                }
                None => return pages,
            }
        }
    }

    #[tokio::test]
    async fn every_cursor_follows_an_item_the_caller_got() {
        // Hidden items in runs, at the start, between pages and at the end.
        let store = Evens::new([1, 3, 2, 5, 7, 9, 4, 6, 11, 8, 13, 15, 17, 10, 19]);
        let pages = all_pages(&store, 2).await;
        assert_eq!(pages, [vec![2, 4], vec![6, 8], vec![10]]);
        // A page that fills exactly on an item the store has more after keeps the
        // store's cursor; the next page then finds nothing more to show.
        let pages = all_pages(&store, 1).await;
        assert_eq!(
            pages,
            [vec![2], vec![4], vec![6], vec![8], vec![10], vec![]]
        );
        let pages = all_pages(&store, 10).await;
        assert_eq!(pages, [vec![2, 4, 6, 8, 10]]);
    }

    #[tokio::test]
    async fn store_pages_are_read_in_batches() {
        let store = Evens::new([1, 3, 5, 7, 2, 9, 4, 6, 11]);
        let page = fill_in(&store, &first(2), 5).await.unwrap();
        assert_eq!(page.items, [2, 4]);
        assert_eq!(page.next_cursor.as_deref(), Some("7"));
        // The first read of 2 holds no visible item; the next, a batch of 5, ends on 4.
        assert_eq!(
            *store.asked.lock().unwrap(),
            [(2, None), (5, Some("2".into()))]
        );
        // A batch holding more visible items than needed is read again, ending on the
        // last one needed.
        let store = Evens::new([1, 3, 2, 4, 6, 8]);
        let page = fill_in(&store, &first(2), 5).await.unwrap();
        assert_eq!(page.items, [2, 4]);
        assert_eq!(page.next_cursor.as_deref(), Some("4"));
        assert_eq!(
            *store.asked.lock().unwrap(),
            [(2, None), (5, Some("2".into())), (2, Some("2".into()))]
        );
        // The batch never goes below `limit`.
        let pages = all_pages_in(&store, 3, 1).await;
        assert_eq!(pages, [vec![2, 4, 6], vec![8]]);
    }

    #[tokio::test]
    async fn a_listing_the_caller_sees_whole_reads_the_store_once() {
        let store = Evens::new([2, 4, 6, 8, 10]);
        let page = fill_in(&store, &first(2), 100).await.unwrap();
        assert_eq!(page.items, [2, 4]);
        assert_eq!(*store.asked.lock().unwrap(), [(2, None)]);
    }

    #[tokio::test]
    async fn a_listing_with_nothing_visible_ends_without_a_cursor() {
        let store = Evens::new([1, 3, 5, 7, 9]);
        let page = fill_in(&store, &first(2), 0).await.unwrap();
        assert_eq!(
            page,
            Page {
                items: vec![],
                next_cursor: None
            }
        );
    }

    #[tokio::test]
    async fn an_overfull_store_page_is_read_again_shorter() {
        // The first read gives 2 and a hidden 3; the second gives 4, the one item still
        // needed, followed by a hidden 5 that the store's cursor would follow...
        let store = Evens::new([2, 3, 4, 5, 6]);
        let page = fill_in(&store, &first(2), 0).await.unwrap();
        assert_eq!(page.items, [2, 4]);
        assert_eq!(page.next_cursor.as_deref(), Some("3"));
        // ...so the same position is read again with a limit that ends on 4.
        assert_eq!(
            *store.asked.lock().unwrap(),
            [(2, None), (2, Some("2".into())), (1, Some("2".into()))]
        );
    }

    #[tokio::test]
    async fn a_store_answering_more_than_asked_is_a_backend_error() {
        let mut store = Evens::new([2, 4, 6, 8]);
        store.overfill = true;
        let err = fill_in(&store, &first(2), 0).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }

    #[tokio::test]
    async fn a_limit_of_zero_is_refused() {
        let store = Evens::new([2]);
        let err = fill_in(&store, &first(0), 0).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }
}
