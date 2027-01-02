use core::cmp::Ordering;
use core::fmt;

use crate::db::Item;
use crate::error::Error;
use crate::record::Record;

type Filter<'a, T> = Box<dyn Fn(&Item<T>) -> bool + 'a>;
type Order<'a, T> = Box<dyn Fn(&Item<T>, &Item<T>) -> Ordering + 'a>;
/// Every record that could be read, oldest first, and an error for each other one.
pub type Loaded<T> = (Vec<Item<T>>, Vec<Error>);

/// A search. Get it from [`Collection::query`](crate::Collection::query) or
/// [`Transaction::query`](crate::Transaction::query).
///
/// Nothing is read until you call [`to_vec`](Self::to_vec), [`to_vec_partial`](Self::to_vec_partial),
/// [`first`](Self::first) or [`count`](Self::count). It always filters, then sorts, then skips, then takes, in whatever order
/// you call them. Records come oldest first unless you sort them.
#[must_use = "a query does nothing until you call `to_vec`, `first` or `count`"]
pub struct Query<'a, T> {
    /// Gets the records that are or are not in the trash.
    load: Box<dyn FnOnce(bool) -> Result<Loaded<T>, Error> + 'a>,
    trashed: bool,
    filters: Vec<Filter<'a, T>>,
    order: Option<Order<'a, T>>,
    skip: usize,
    take: usize,
}

impl<'a, T: Record + 'a> Query<'a, T> {
    pub(crate) fn new(load: impl FnOnce(bool) -> Result<Loaded<T>, Error> + 'a) -> Self {
        Self {
            load: Box::new(load),
            trashed: false,
            filters: Vec::new(),
            order: None,
            skip: 0,
            take: usize::MAX,
        }
    }

    /// Searches the trash instead.
    pub const fn in_trash(mut self) -> Self {
        self.trashed = true;
        self
    }

    /// Keeps the records for which `keep` returns true. With several filters, all must.
    pub fn filter(mut self, keep: impl Fn(&Item<T>) -> bool + 'a) -> Self {
        self.filters.push(Box::new(keep));
        self
    }

    /// Sorts by `key`, smallest first.
    ///
    /// `None` comes first. To put it last, use `|t| (t.due.is_none(), t.due)`.
    pub fn order_by<K: Ord>(mut self, key: impl Fn(&Item<T>) -> K + 'a) -> Self {
        self.order = None;
        self.then_by(key)
    }

    /// Sorts by `key`, largest first.
    pub fn order_by_desc<K: Ord>(mut self, key: impl Fn(&Item<T>) -> K + 'a) -> Self {
        self.order = None;
        self.then_by_desc(key)
    }

    /// Sorts records that are equal so far by `key`, smallest first.
    pub fn then_by<K: Ord>(self, key: impl Fn(&Item<T>) -> K + 'a) -> Self {
        self.then(move |a, b| key(a).cmp(&key(b)))
    }

    /// Sorts records that are equal so far by `key`, largest first.
    pub fn then_by_desc<K: Ord>(self, key: impl Fn(&Item<T>) -> K + 'a) -> Self {
        self.then(move |a, b| key(b).cmp(&key(a)))
    }

    fn then(mut self, next: impl Fn(&Item<T>, &Item<T>) -> Ordering + 'a) -> Self {
        self.order = Some(match self.order.take() {
            None => Box::new(next),
            Some(order) => Box::new(move |a, b| order(a, b).then_with(|| next(a, b))),
        });
        self
    }

    /// Leaves out the first `count` records.
    pub const fn skip(mut self, count: usize) -> Self {
        self.skip = count;
        self
    }

    /// Returns at most `count` records.
    pub const fn take(mut self, count: usize) -> Self {
        self.take = count;
        self
    }

    /// Runs the search. If any record in the collection cannot be read, that is an error.
    pub fn to_vec(self) -> Result<Vec<Item<T>>, Error> {
        let (items, errors) = self.to_vec_partial()?;
        errors.into_iter().next().map_or(Ok(items), Err)
    }

    /// Runs the search and leaves out records that cannot be read. Returns an error for each of
    /// them as well, so that one damaged record does not hide the rest.
    pub fn to_vec_partial(self) -> Result<Loaded<T>, Error> {
        let (mut items, errors) = (self.load)(self.trashed)?;
        items.retain(|item| self.filters.iter().all(|keep| keep(item)));
        if let Some(order) = &self.order {
            items.sort_by(order);
        }
        let items = items.into_iter().skip(self.skip).take(self.take);
        Ok((items.collect(), errors))
    }

    /// Runs the search and returns the first record.
    pub fn first(self) -> Result<Option<Item<T>>, Error> {
        let take = self.take.min(1);
        Ok(self.take(take).to_vec()?.pop())
    }

    /// Runs the search and counts the records.
    pub fn count(mut self) -> Result<usize, Error> {
        self.order = None;
        Ok(self.to_vec()?.len())
    }
}

impl<T: Record> fmt::Debug for Query<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Query({:?})", T::COLLECTION)
    }
}
