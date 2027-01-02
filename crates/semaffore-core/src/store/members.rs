//! The ids of a whole set held in memory.

use std::fmt;
use std::hash::BuildHasher as _;

use hashbrown::HashTable;

/// The ids of a segment whose whole set is held: a snapshot, or a small lookup set.
///
/// The ids lie one after the other in one text, and the table holds where each of them is. A set of hundreds of
/// thousands of ids is held for as long as the relay runs, and a `HashSet<String>` takes about twice as much memory for
/// it: an allocation for each id, and three words in a table that is up to half empty.
///
/// # Examples
///
/// ```
/// use semaffore_core::Members;
///
/// let members: Members = ["u-1", "u-2", "u-1"].into_iter().collect();
///
/// assert_eq!(members.len(), 2);
/// assert!(members.contains("u-1"));
/// assert!(!members.contains("u-3"));
/// ```
#[derive(Clone, Default)]
pub struct Members {
    /// The standard library's hasher (`SipHash`), not `foldhash`: the ids are user data (from a store or a segments
    /// file) and the id looked up comes from a request, so either may be chosen to collide. `foldhash` does not claim
    /// to resist that; its `quality` variant is for statistics, not for attackers. A lookup costs about 18 ns more.
    hasher: std::hash::RandomState,
    /// One, until its text is too long for a [`Place`]; none for an empty set.
    blocks: Vec<Block>,
}

#[derive(Clone, Default)]
struct Block {
    places: HashTable<Place>,
    text: String,
}

/// Where an id is in the text of its block.
#[derive(Clone, Copy)]
struct Place {
    start: u32,
    len: u32,
}

impl Block {
    fn id(&self, place: Place) -> Option<&str> {
        id_at(&self.text, place)
    }
}

fn id_at(text: &str, place: Place) -> Option<&str> {
    let start = usize::try_from(place.start).ok()?;
    let len = usize::try_from(place.len).ok()?;
    text.get(start..start.checked_add(len)?)
}

impl Members {
    /// An empty set with room reserved for `entries` ids so building a set of known size avoids repeated growth.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Members;
    ///
    /// let mut members = Members::with_capacity(2);
    /// members.insert("u-1");
    /// members.insert("u-2");
    /// assert_eq!(members.len(), 2);
    /// ```
    #[must_use]
    pub fn with_capacity(entries: usize) -> Self {
        if entries == 0 {
            return Self::default();
        }
        Self {
            hasher: std::hash::RandomState::default(),
            blocks: vec![Block {
                places: HashTable::with_capacity(entries),
                text: String::with_capacity(entries.saturating_mul(16)),
            }],
        }
    }

    /// Whether `id` is one of the ids.
    #[must_use]
    pub fn contains(&self, id: &str) -> bool {
        if self.blocks.is_empty() {
            return false;
        }
        let hash = self.hasher.hash_one(id);
        self.blocks.iter().any(|block| {
            block
                .places
                .find(hash, |place| block.id(*place) == Some(id))
                .is_some()
        })
    }

    /// Add `id`, unless it is there. An id of 4 GiB or more is left out: no request can ask for it.
    pub fn insert(&mut self, id: &str) {
        let Ok(len) = u32::try_from(id.len()) else {
            return;
        };
        let hash = self.hasher.hash_one(id);
        let exists = self.blocks.iter().any(|block| {
            block
                .places
                .find(hash, |place| block.id(*place) == Some(id))
                .is_some()
        });
        if exists {
            return;
        }
        let start = |block: &Block| u32::try_from(block.text.len()).ok();
        let start = self.blocks.last().and_then(start).unwrap_or_else(|| {
            self.blocks.push(Block::default());
            0
        });
        let Some(Block { places, text }) = self.blocks.last_mut() else {
            return;
        };
        text.push_str(id);
        let hasher = &self.hasher;
        places.insert_unique(hash, Place { start, len }, |place| {
            hasher.hash_one(id_at(text, *place).unwrap_or_default())
        });
    }

    /// The number of ids.
    #[must_use]
    pub fn len(&self) -> usize {
        self.blocks.iter().map(|block| block.places.len()).sum()
    }

    /// Whether there is no id.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The ids, in no order.
    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.blocks
            .iter()
            .flat_map(|block| block.places.iter().filter_map(|place| block.id(*place)))
    }

    /// The same ids with no room for more, for a set that is complete.
    #[must_use]
    pub fn fitted(mut self) -> Self {
        let hasher = &self.hasher;
        for block in &mut self.blocks {
            if block.text.capacity() > block.text.len() {
                // a copy: an allocator may leave a text that is told to shrink where it is, with all its room
                block.text = block.text.as_str().to_owned();
            }
            if block.places.capacity() > block.places.len() {
                let text = &block.text;
                block.places.shrink_to_fit(|place| {
                    hasher.hash_one(id_at(text, *place).unwrap_or_default())
                });
            }
        }
        self
    }
}

impl<T: AsRef<str>> Extend<T> for Members {
    fn extend<I: IntoIterator<Item = T>>(&mut self, ids: I) {
        for id in ids {
            self.insert(id.as_ref());
        }
    }
}

impl<T: AsRef<str>> FromIterator<T> for Members {
    fn from_iter<I: IntoIterator<Item = T>>(ids: I) -> Self {
        let mut members = Self::default();
        members.extend(ids);
        members
    }
}

impl PartialEq for Members {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|id| other.contains(id))
    }
}

impl Eq for Members {}

/// The ids are user data: only their number is shown.
impl fmt::Debug for Members {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Members")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}
