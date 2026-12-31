//! Clean-room Space-Saving (Metwally et al.) bounded heavy-hitter tracker.

use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct HeavyHitter {
    pub item: String,
    pub count: u64,
    pub max_error: u64,
}

#[derive(Debug)]
pub struct SpaceSaving {
    capacity: usize,
    entries: HashMap<String, (u64, u64)>, // item -> (count, error)
}

impl SpaceSaving {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(4);
        Self {
            capacity: cap,
            entries: HashMap::with_capacity(cap),
        }
    }

    pub fn observe(&mut self, item: &str) {
        if let Some(entry) = self.entries.get_mut(item) {
            entry.0 += 1;
            return;
        }
        if self.entries.len() < self.capacity {
            self.entries.insert(item.to_string(), (1, 0));
            return;
        }
        // Evict the entry with the lowest count and inherit its count as error bound.
        let min_key = self
            .entries
            .iter()
            .min_by_key(|(_, (count, err))| (*count, *err))
            .map(|(k, _)| k.clone());
        if let Some(k) = min_key {
            let (min_count, _) = self.entries.remove(&k).unwrap_or((0, 0));
            self.entries
                .insert(item.to_string(), (min_count + 1, min_count));
        }
    }

    pub fn top_k(&self, k: usize) -> Vec<HeavyHitter> {
        let mut out: Vec<HeavyHitter> = self
            .entries
            .iter()
            .map(|(item, &(count, max_error))| HeavyHitter {
                item: item.clone(),
                count,
                max_error,
            })
            .collect();
        out.sort_by_key(|h| std::cmp::Reverse(h.count));
        out.truncate(k);
        out
    }

    pub fn memory_bytes(&self) -> usize {
        self.entries.keys().map(|k| k.len() + 32).sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifies_heavy_hitters_with_bounded_error() {
        let mut ss = SpaceSaving::new(8);
        for i in 0..500usize {
            let key = if i % 2 == 0 {
                "checkout:user_id".to_string()
            } else if i % 5 == 0 {
                "search:trace_id".to_string()
            } else {
                format!("noise:k{i}")
            };
            ss.observe(&key);
        }
        let top = ss.top_k(2);
        assert_eq!(top[0].item, "checkout:user_id");
        assert!(top[0].count >= 250);
        assert!(top[0].count - top[0].max_error <= 250);
    }
}
