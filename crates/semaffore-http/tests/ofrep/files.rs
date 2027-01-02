//! A source of documents held in memory, for the rows that drive a real reload through the loader.

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use semaffore_core::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
/// A store of documents held in memory; the version of an object is its content.
#[derive(Clone, Default)]
pub(crate) struct Files(Arc<Mutex<BTreeMap<String, String>>>);

impl Files {
    pub(crate) fn put(&self, key: &str, body: &str) {
        let mut held = self.0.lock();
        held.insert(key.to_owned(), body.to_owned());
    }

    fn get(&self, key: &str) -> Option<String> {
        let held = self.0.lock();
        held.get(key).cloned()
    }
}

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let held = self.0.lock();
            Ok(held
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(body.clone()),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = self.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(body.clone()),
                body: body.into_bytes(),
                modified: None,
            })
        })
    }
}
