//! Unused space of a frame file, see [`super`].

use std::collections::{BTreeMap, BTreeSet};

/// Free space reaches up to here. No file is this long.
pub(super) const LIMIT: u64 = 1 << 60;

/// Most gaps that one search looks at.
const SEARCH_LIMIT: usize = 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Gap {
    pub start: u64,
    pub end: u64,
    /// False if only the list in the file says so. Then the chunk before it has to be
    /// looked at first.
    pub trusted: bool,
}

impl Gap {
    fn len(&self) -> u64 {
        self.end - self.start
    }
}

/// Ranges that nobody uses, never next to each other.
#[derive(Debug, Default)]
pub(super) struct FreeSpace {
    /// Start to end and `trusted`.
    by_place: BTreeMap<u64, (u64, bool)>,
    /// Length and start.
    by_size: BTreeSet<(u64, u64)>,
    /// What happened since [`FreeSpace::begin`], to take it back if an edit fails.
    journal: Option<Vec<Change>>,
}

#[derive(Debug)]
enum Change {
    Added(Gap),
    Removed(Gap),
}

impl FreeSpace {
    /// From gaps in order that do not touch each other. Much faster than one by one.
    pub fn of_untrusted(gaps: &[(u64, u64)]) -> Self {
        let by_place = gaps.iter().map(|&(start, end)| (start, (end, false)));
        let by_size = gaps.iter().map(|&(start, end)| (end - start, start));
        Self {
            by_place: by_place.collect(),
            by_size: by_size.collect(),
            journal: None,
        }
    }

    /// Start to note changes for [`FreeSpace::rollback`].
    pub fn begin(&mut self) {
        self.journal = Some(Vec::new());
    }

    pub fn keep(&mut self) {
        self.journal = None;
    }

    pub fn rollback(&mut self) {
        for change in self.journal.take().unwrap_or_default().into_iter().rev() {
            match change {
                Change::Added(gap) => self.remove(gap),
                Change::Removed(gap) => self.insert(gap),
            }
        }
    }

    fn insert(&mut self, gap: Gap) {
        self.by_place.insert(gap.start, (gap.end, gap.trusted));
        self.by_size.insert((gap.len(), gap.start));
        if let Some(journal) = &mut self.journal {
            journal.push(Change::Added(gap));
        }
    }

    fn remove(&mut self, gap: Gap) {
        self.by_place.remove(&gap.start);
        self.by_size.remove(&(gap.len(), gap.start));
        if let Some(journal) = &mut self.journal {
            journal.push(Change::Removed(gap));
        }
    }

    /// The last gap that starts at or before `place`.
    fn at_or_before(&self, place: u64) -> Option<Gap> {
        self.by_place
            .range(..=place)
            .next_back()
            .map(|(&start, &(end, trusted))| Gap {
                start,
                end,
                trusted,
            })
    }

    /// Mark `start..end` as used. Parts of it may be used already.
    pub fn take(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let first = self.at_or_before(start).filter(|gap| gap.end > start);
        let from = first.map_or(start, |gap| gap.start);
        let hit: Vec<Gap> = self
            .by_place
            .range(from..end)
            .map(|(&start, &(end, trusted))| Gap {
                start,
                end,
                trusted,
            })
            .collect();
        for gap in hit {
            self.remove(gap);
            if gap.start < start {
                self.insert(Gap { end: start, ..gap });
            }
            if gap.end > end {
                self.insert(Gap { start: end, ..gap });
            }
        }
    }

    /// Mark `start..end` as free and join it with the gaps next to it.
    pub fn give(&mut self, start: u64, end: u64, trusted: bool) {
        if start >= end {
            return;
        }
        self.take(start, end);
        let mut gap = Gap {
            start,
            end,
            trusted,
        };
        if let Some(before) = self.at_or_before(start).filter(|gap| gap.end == start) {
            self.remove(before);
            gap.start = before.start;
            gap.trusted &= before.trusted;
        }
        if let Some(&(after_end, after_trusted)) = self.by_place.get(&end) {
            self.remove(Gap {
                start: end,
                end: after_end,
                trusted: after_trusted,
            });
            gap.end = after_end;
            gap.trusted &= after_trusted;
        }
        self.insert(gap);
    }

    /// The smallest gap with room for `len` bytes in `floor..below`, and the place in it.
    pub fn best_fit(&self, len: u64, floor: u64, below: u64) -> Option<(u64, Gap)> {
        self.by_size
            .range((len, 0)..)
            .take(SEARCH_LIMIT)
            .find_map(|&(_, start)| {
                let gap = self.at_or_before(start)?;
                let place = start.max(floor);
                let end = place.checked_add(len)?;
                (end <= gap.end.min(below)).then_some((place, gap))
            })
    }

    /// Gaps from `from` on, the first one cut there.
    pub fn gaps_from(&self, from: u64) -> impl Iterator<Item = Gap> + '_ {
        let first = self.at_or_before(from).map_or(from, |gap| gap.start);
        self.by_place
            .range(first..)
            .filter(move |(_, &(end, _))| end > from)
            .map(move |(&start, &(end, trusted))| Gap {
                start: start.max(from),
                end,
                trusted,
            })
    }

    pub fn is_free(&self, start: u64, end: u64) -> bool {
        self.at_or_before(start).is_some_and(|gap| gap.end >= end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(space: &FreeSpace, used: &[bool]) {
        let mut found = vec![true; used.len()];
        let mut last = None;
        for gap in space.gaps_from(0) {
            assert!(gap.start < gap.end);
            assert!(last.is_none_or(|last| last < gap.start), "gaps not joined");
            last = Some(gap.end);
            found[gap.start as usize..gap.end as usize].fill(false);
        }
        assert_eq!(found, used);
        let mut sizes: Vec<_> = space
            .gaps_from(0)
            .map(|gap| (gap.end - gap.start, gap.start))
            .collect();
        sizes.sort_unstable();
        assert_eq!(sizes, space.by_size.iter().copied().collect::<Vec<_>>());
    }

    #[test]
    fn free_space_is_like_a_list_of_bytes() {
        let mut seed = 1u64;
        let mut random = move |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        let mut space = FreeSpace::default();
        let mut used = vec![true; 200];
        for _ in 0..3000 {
            let before = used.clone();
            space.begin();
            for _ in 0..1 + random(4) {
                let start = random(200);
                let end = start + random(200 - start + 1).min(30);
                let is_used = random(2) == 0;
                match is_used {
                    true => space.take(start, end),
                    false => space.give(start, end, random(3) > 0),
                }
                used[start as usize..end as usize].fill(is_used);
                check(&space, &used);
            }
            let (len, floor) = (1 + random(20), random(200));
            let below = floor + random(200 - floor + 1);
            let smallest = space
                .gaps_from(0)
                .filter(|gap| gap.start.max(floor) + len <= gap.end.min(below))
                .map(|gap| gap.end - gap.start)
                .min();
            let found = space.best_fit(len, floor, below);
            assert_eq!(found.map(|(_, gap)| gap.end - gap.start), smallest);
            if let Some((place, _)) = found {
                assert!(space.is_free(place, place + len));
            }
            match random(2) {
                0 => {
                    space.rollback();
                    used = before;
                }
                _ => space.keep(),
            }
            check(&space, &used);
        }
    }
}
