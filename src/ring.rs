//! Consistent routing by key (rendezvous / highest-random-weight hashing).
//!
//! Discord routes every request for a channel to the same data-service
//! instance, so coalescing catches all of that channel's concurrent reads.
//! Rendezvous hashing gives the same property: a key always maps to the same
//! node, and when a node joins or leaves only the keys on that node move.

/// Stable 64-bit FNV-1a; identical on every machine and every build.
pub fn stable_hash(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // final avalanche (splitmix64) so similar keys spread well
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// A set of nodes that keys are routed across.
#[derive(Debug, Clone, Default)]
pub struct Ring {
    nodes: Vec<(String, u32)>,
}

impl Ring {
    /// Nodes with equal weight.
    pub fn new<I, S>(nodes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            nodes: nodes.into_iter().map(|n| (n.into(), 1)).collect(),
        }
    }

    /// Add a node with a weight (bigger machines take more keys).
    pub fn add(&mut self, node: impl Into<String>, weight: u32) {
        self.nodes.push((node.into(), weight.max(1)));
    }

    /// Remove a node by name.
    pub fn remove(&mut self, node: &str) {
        self.nodes.retain(|(n, _)| n != node);
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// The node responsible for `key`.
    pub fn route(&self, key: &str) -> Option<&str> {
        self.ranked(key).next()
    }

    /// Nodes in preference order for `key` (first = owner, then fallbacks).
    pub fn ranked<'a>(&'a self, key: &str) -> impl Iterator<Item = &'a str> + 'a {
        let mut scored: Vec<(f64, &str)> = self
            .nodes
            .iter()
            .map(|(node, weight)| {
                let mut buf = Vec::with_capacity(node.len() + key.len() + 1);
                buf.extend_from_slice(node.as_bytes());
                buf.push(0);
                buf.extend_from_slice(key.as_bytes());
                // weighted rendezvous: score = -w / ln(u), u in (0,1)
                let u = (stable_hash(&buf) >> 11) as f64 / (1u64 << 53) as f64;
                let u = u.clamp(f64::MIN_POSITIVE, 1.0 - f64::EPSILON);
                (-(*weight as f64) / u.ln(), node.as_str())
            })
            .collect();
        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        scored.into_iter().map(|(_, n)| n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_key_same_node() {
        let r = Ring::new(["a", "b", "c"]);
        assert_eq!(r.route("chan-1"), r.route("chan-1"));
    }

    #[test]
    fn removing_a_node_only_moves_its_keys() {
        let full = Ring::new(["a", "b", "c", "d"]);
        let mut less = full.clone();
        less.remove("d");
        for i in 0..2000 {
            let k = format!("k{i}");
            let before = full.route(&k).unwrap();
            if before != "d" {
                assert_eq!(less.route(&k).unwrap(), before);
            }
        }
    }

    #[test]
    fn spreads_keys() {
        let r = Ring::new(["a", "b", "c", "d"]);
        let mut counts = std::collections::HashMap::new();
        for i in 0..8000 {
            *counts.entry(r.route(&format!("k{i}")).unwrap()).or_insert(0) += 1;
        }
        for (_, n) in counts {
            assert!((1500..2500).contains(&n), "{n}");
        }
    }
}
