use std::{convert::Infallible, future, hash::Hash, time::Instant};

use dashmap::DashMap;

use crate::{LimitResult, Micros, Store};

pub struct MemoryStore<K> {
    epoch: Instant,
    limiters: DashMap<K, Micros>,
}

impl<K> MemoryStore<K>
where
    K: Hash + Eq,
{
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            limiters: DashMap::new(),
            epoch: Instant::now(),
        }
    }
}
impl<K> Store<K> for MemoryStore<K>
where
    K: Hash + Eq + Send + Sync,
{
    type Error = Infallible;

    fn measure_and_replace<F>(
        &self,
        key: K,
        decide: F,
    ) -> impl Future<Output = Result<LimitResult, Self::Error>> + Send
    where
        F: Fn(crate::Micros, Option<crate::Micros>) -> (LimitResult, Option<crate::Micros>),
    {
        let entry = self.limiters.entry(key);
        let tat = match &entry {
            dashmap::Entry::Occupied(occupied_entry) => Some(*occupied_entry.get()),
            dashmap::Entry::Vacant(_) => None,
        };
        let now = self.epoch.elapsed().into();

        let (rst, new_tat) = decide(now, tat);

        if let Some(new_tat) = new_tat {
            entry.insert(new_tat);
        }
        future::ready(Ok(rst))
    }
}
