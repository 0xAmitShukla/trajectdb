//! In the WASM build, use one hash table implementation per key type and
//! store each pool's payloads contiguously. Edge pools only insert and
//! replace, so an index remains valid for the lifetime of its pool.
use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::ops::Index;

#[derive(Debug, Clone)]
pub(super) struct PoolMap<K, V> {
    index: HashMap<K, usize>,
    rows: Vec<V>,
}

impl<K, V> Default for PoolMap<K, V> {
    fn default() -> Self {
        Self {
            index: HashMap::new(),
            rows: Vec::new(),
        }
    }
}

impl<K: Eq + Hash, V> PoolMap<K, V> {
    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn keys(&self) -> std::collections::hash_map::Keys<'_, K, usize> {
        self.index.keys()
    }

    pub(super) fn values(&self) -> std::slice::Iter<'_, V> {
        self.rows.iter()
    }

    pub(super) fn insert(&mut self, key: K, value: V) {
        let slot = *self.index.entry(key).or_insert(self.rows.len());
        if slot == self.rows.len() {
            self.rows.push(value);
        } else {
            self.rows[slot] = value;
        }
    }

    pub(super) fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        let slot = *self.index.entry(key).or_insert(self.rows.len());
        if slot == self.rows.len() {
            self.rows.push(V::default());
        }
        &mut self.rows[slot]
    }

    pub(super) fn get<Q: ?Sized + Eq + Hash>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.rows.get(*self.index.get(key)?)
    }

    pub(super) fn get_mut<Q: ?Sized + Eq + Hash>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        self.rows.get_mut(*self.index.get(key)?)
    }

    pub(super) fn contains_key<Q: ?Sized + Eq + Hash>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.index.contains_key(key)
    }
}

impl<K: Eq + Hash + Borrow<Q>, V, Q: ?Sized + Eq + Hash> Index<&Q> for PoolMap<K, V> {
    type Output = V;
    fn index(&self, key: &Q) -> &V {
        &self.rows[self.index[key]]
    }
}

pub(super) struct PoolMapIter<'a, K, V> {
    keys: std::collections::hash_map::Iter<'a, K, usize>,
    rows: &'a [V],
}

impl<'a, K, V> Iterator for PoolMapIter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        let (k, &slot) = self.keys.next()?;
        Some((k, &self.rows[slot]))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.keys.size_hint()
    }
}

impl<'a, K, V> IntoIterator for &'a PoolMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = PoolMapIter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        PoolMapIter {
            keys: self.index.iter(),
            rows: &self.rows,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::PoolMap;

    #[test]
    fn replacements_survive_index_and_payload_growth() {
        let mut map = PoolMap::default();
        for n in 0..2048 {
            map.insert(format!("document-{n}"), vec![n]);
        }
        let before = map.clone();
        map.insert("document-1".to_string(), vec![22]);
        map.get_mut("document-1").unwrap().push(33);
        map.get_or_insert_default("document-default".to_string()).push(99);
        assert_eq!(map["document-default"], [99]);
        assert_eq!(map.len(), 2049);
        assert_eq!(map.keys().count(), map.len());
        assert_eq!(map.values().len(), map.len());
        assert_eq!((&map).into_iter().count(), map.len());
        assert!(map.contains_key("document-1"));
        assert_eq!(map["document-1"], [22, 33]);
        assert_eq!(before["document-1"], [1]);
        assert_eq!(map.get("document-2047"), Some(&vec![2047]));
        assert_eq!(map.get("absent"), None);
        assert_eq!(map.get_mut("absent"), None);
    }
}
