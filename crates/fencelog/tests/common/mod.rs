//! Tests run in memory, and also on the store at `FENCELOG_STORE_URL` when it is set, such as
//! `s3://fencelog`, `gs://fencelog` or `az://fencelog`. That store reads its configuration from
//! the `AWS_*`, `GOOGLE_*` or `AZURE_*` variables, and tests write under the URL's path.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use object_store::{ObjectStore, parse_url_opts};
use url::Url;

pub fn stores() -> Vec<Arc<dyn ObjectStore>> {
    let mut stores: Vec<Arc<dyn ObjectStore>> = vec![Arc::new(InMemory::new())];
    if let Ok(url) = std::env::var("FENCELOG_STORE_URL") {
        stores.push(store_at(&url));
    }
    stores
}

fn store_at(url: &str) -> Arc<dyn ObjectStore> {
    let url = Url::parse(url).expect("FENCELOG_STORE_URL is a URL");
    let config = std::env::vars().filter(|(key, _)| {
        ["AWS_", "GOOGLE_", "AZURE_"]
            .iter()
            .any(|prefix| key.starts_with(prefix))
    });
    let (store, root) = parse_url_opts(&url, config).expect("valid store configuration");
    Arc::new(PrefixStore::new(store, root))
}

pub fn unique_path(test: &str) -> Path {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    Path::from(format!("fencelog-tests/{test}-{nanos}"))
}
