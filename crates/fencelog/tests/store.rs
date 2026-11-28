//! The store behaviour the protocol relies on. A store that fails one of these tests cannot run
//! Fencelog safely.

mod common;

use fencelog_core::format::SEGMENT_HEADER_LEN;
use futures::future::join_all;
use object_store::{
    GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    UpdateVersion,
};

use common::{stores, unique_path};

fn create() -> PutOptions {
    PutOptions::from(PutMode::Create)
}

fn update(version: impl Into<UpdateVersion>) -> PutOptions {
    PutOptions::from(PutMode::Update(version.into()))
}

#[tokio::test(flavor = "multi_thread")]
async fn create_fails_when_the_object_exists() {
    for store in stores() {
        let path = unique_path("create").join("object");
        store.put_opts(&path, "a".into(), create()).await.unwrap();

        let again = store.put_opts(&path, "b".into(), create()).await;
        assert!(
            matches!(again, Err(object_store::Error::AlreadyExists { .. })),
            "{again:?}"
        );
        assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap(), "a");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_creates_have_exactly_one_winner() {
    for store in stores() {
        let path = unique_path("create-race").join("object");
        let attempts = (0..16).map(|i| {
            let payload = PutPayload::from(format!("writer {i}"));
            store.put_opts(&path, payload, create())
        });
        let results = join_all(attempts).await;

        let winners: Vec<usize> = (0..results.len()).filter(|&i| results[i].is_ok()).collect();
        assert_eq!(winners.len(), 1, "{results:?}");
        for result in results.iter().filter(|result| result.is_err()) {
            assert!(
                matches!(result, Err(object_store::Error::AlreadyExists { .. })),
                "{result:?}"
            );
        }
        let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(stored, format!("writer {}", winners[0]));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn update_requires_the_current_version() {
    for store in stores() {
        let path = unique_path("update").join("object");
        let first = store.put_opts(&path, "a".into(), create()).await.unwrap();

        let second = store
            .put_opts(&path, "b".into(), update(first.clone()))
            .await
            .unwrap();
        let stale = store.put_opts(&path, "c".into(), update(first)).await;
        assert!(
            matches!(stale, Err(object_store::Error::Precondition { .. })),
            "{stale:?}"
        );

        store
            .put_opts(&path, "d".into(), update(second))
            .await
            .unwrap();
        let read = store.get(&path).await.unwrap();
        let read_version = UpdateVersion {
            e_tag: read.meta.e_tag.clone(),
            version: read.meta.version.clone(),
        };
        assert_eq!(read.bytes().await.unwrap(), "d");
        store
            .put_opts(&path, "e".into(), update(read_version))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_updates_have_exactly_one_winner() {
    for store in stores() {
        let path = unique_path("update-race").join("object");
        let base = store.put_opts(&path, "a".into(), create()).await.unwrap();
        let attempts = (0..16).map(|i| {
            let payload = PutPayload::from(format!("writer {i}"));
            store.put_opts(&path, payload, update(base.clone()))
        });
        let results = join_all(attempts).await;

        let winners: Vec<usize> = (0..results.len()).filter(|&i| results[i].is_ok()).collect();
        assert_eq!(winners.len(), 1, "{results:?}");
        // S3 may answer a concurrent If-Match write with 409, which object_store reports as
        // AlreadyExists.
        for result in results.iter().filter(|result| result.is_err()) {
            assert!(
                matches!(
                    result,
                    Err(object_store::Error::Precondition { .. }
                        | object_store::Error::AlreadyExists { .. })
                ),
                "{result:?}"
            );
        }
        let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(stored, format!("writer {}", winners[0]));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ranged_reads_return_exactly_the_range() {
    for store in stores() {
        let root = unique_path("range");
        let segment = root.clone().join("segment");
        let fence = root.join("fence");
        store.put(&segment, vec![7; 1000].into()).await.unwrap();
        store
            .put(&fence, vec![7; SEGMENT_HEADER_LEN].into())
            .await
            .unwrap();

        for path in [segment, fence] {
            let options = GetOptions {
                range: Some(GetRange::Bounded(0..SEGMENT_HEADER_LEN as u64)),
                ..GetOptions::default()
            };
            let read = store.get_opts(&path, options).await.unwrap();
            assert_eq!(
                read.bytes().await.unwrap().as_ref(),
                [7; SEGMENT_HEADER_LEN]
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_objects_are_reported_as_not_found() {
    for store in stores() {
        let path = unique_path("missing").join("object");
        let read = store.get(&path).await;
        assert!(
            matches!(read, Err(object_store::Error::NotFound { .. })),
            "{read:?}"
        );

        store.put(&path, "a".into()).await.unwrap();
        store.delete(&path).await.unwrap();
        let read = store.get(&path).await;
        assert!(
            matches!(read, Err(object_store::Error::NotFound { .. })),
            "{read:?}"
        );

        let delete_again = store.delete(&path).await;
        assert!(
            matches!(
                delete_again,
                Ok(()) | Err(object_store::Error::NotFound { .. })
            ),
            "{delete_again:?}"
        );
    }
}
