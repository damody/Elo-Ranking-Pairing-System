//! A short list that lives on the stack: matches hold at most ten parties, and the search
//! looks at far too many groups to allocate each of them.
use std::ops::{Deref, DerefMut};

#[derive(Clone, Copy, Debug)]
pub(super) struct Few<T, const N: usize> {
    len: usize,
    items: [T; N],
}
impl<T: Copy + Default, const N: usize> Default for Few<T, N> {
    fn default() -> Self {
        Self {
            len: 0,
            items: [T::default(); N],
        }
    }
}
impl<T, const N: usize> Few<T, N> {
    /// Panics when the list is full.
    pub fn push(&mut self, item: T) {
        self.items[self.len] = item;
        self.len += 1;
    }
    pub fn pop(&mut self) {
        self.len = self.len.saturating_sub(1);
    }
}
impl<T, const N: usize> Deref for Few<T, N> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.items[..self.len]
    }
}
impl<T, const N: usize> DerefMut for Few<T, N> {
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.items[..self.len]
    }
}
impl<T, const N: usize> Extend<T> for Few<T, N> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, items: I) {
        for item in items {
            self.push(item);
        }
    }
}
impl<T: Copy + Default, const N: usize> FromIterator<T> for Few<T, N> {
    fn from_iter<I: IntoIterator<Item = T>>(items: I) -> Self {
        let mut few = Self::default();
        few.extend(items);
        few
    }
}
