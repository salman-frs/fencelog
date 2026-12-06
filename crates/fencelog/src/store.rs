use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fencelog_core::format::{
    CHUNK_HEADER_LEN, CHUNKS_DIR, MANIFEST_KEY, SEGMENT_HEADER_LEN, SEGMENTS_DIR,
};
use fencelog_core::{IoError, IoResult, Listed, Op, Response, Version};
use object_store::path::Path;
use object_store::{
    GetOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
};

/// Executes protocol requests against one log's objects.
#[derive(Debug, Clone)]
pub(crate) struct Store {
    inner: Arc<dyn ObjectStore>,
    root: Path,
    request_timeout: Duration,
}

impl Store {
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, root: Path, request_timeout: Duration) -> Store {
        Store {
            inner,
            root,
            request_timeout,
        }
    }

    pub(crate) async fn execute(&self, op: Op) -> IoResult {
        tokio::time::timeout(self.request_timeout, self.send(op))
            .await
            .unwrap_or_else(|_| {
                let timeout = self.request_timeout;
                Err(IoError::Unavailable(format!(
                    "request timed out after {timeout:?}"
                )))
            })
    }

    async fn send(&self, op: Op) -> IoResult {
        match op {
            Op::GetManifest => self.get(MANIFEST_KEY, None).await,
            Op::PutManifest { body, expected } => {
                let mode = match expected {
                    None => PutMode::Create,
                    Some(Version { e_tag, version }) => {
                        PutMode::Update(UpdateVersion { e_tag, version })
                    }
                };
                self.put(MANIFEST_KEY, body, mode).await
            }
            Op::GetSegmentHeader { segment } => {
                let header = 0..SEGMENT_HEADER_LEN as u64;
                self.get(&segment.key(), Some(header)).await
            }
            Op::GetSegment { segment } => self.get(&segment.key(), None).await,
            Op::PutSegment { segment, body } => {
                self.put(&segment.key(), body, PutMode::Create).await
            }
            Op::DeleteSegment { segment } => self.delete(&segment.key()).await,
            Op::GetChunkHeader { chunk } => {
                let header = 0..CHUNK_HEADER_LEN as u64;
                self.get(&chunk.key(), Some(header)).await
            }
            Op::GetChunk { chunk } => self.get(&chunk.key(), None).await,
            Op::PutChunk { chunk, body } => self.put(&chunk.key(), body, PutMode::Create).await,
            Op::DeleteChunk { chunk } => self.delete(&chunk.key()).await,
            Op::ListSegments => self.list(SEGMENTS_DIR).await,
            Op::ListChunks => self.list(CHUNKS_DIR).await,
        }
    }

    async fn list(&self, dir: &str) -> IoResult {
        let objects = self
            .inner
            .list_with_delimiter(Some(&self.path(dir)))
            .await
            .map_err(io_error)?
            .objects;
        let listed = objects
            .into_iter()
            .filter_map(|object| {
                let name = object.location.filename()?;
                Some(Listed {
                    key: format!("{dir}/{name}"),
                    len: object.size,
                })
            })
            .collect();
        Ok(Response {
            listed,
            ..Response::default()
        })
    }

    async fn delete(&self, key: &str) -> IoResult {
        match self.inner.delete(&self.path(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(Response::default()),
            Err(error) => Err(io_error(error)),
        }
    }

    async fn get(&self, key: &str, range: Option<Range<u64>>) -> IoResult {
        let options = GetOptions {
            range: range.map(Into::into),
            ..GetOptions::default()
        };
        let result = self
            .inner
            .get_opts(&self.path(key), options)
            .await
            .map_err(get_error)?;
        let version = Version {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        let body = result.bytes().await.map_err(io_error)?;
        Ok(Response {
            body,
            version,
            ..Response::default()
        })
    }

    async fn put(&self, key: &str, body: Bytes, mode: PutMode) -> IoResult {
        let options = PutOptions {
            mode,
            ..PutOptions::default()
        };
        let result = self
            .inner
            .put_opts(&self.path(key), PutPayload::from(body), options)
            .await
            .map_err(io_error)?;
        Ok(Response {
            version: Version {
                e_tag: result.e_tag,
                version: result.version,
            },
            ..Response::default()
        })
    }

    fn path(&self, key: &str) -> Path {
        let mut path = self.root.clone();
        path.extend(key.split('/'));
        path
    }
}

fn get_error(error: object_store::Error) -> IoError {
    match error {
        object_store::Error::PermissionDenied { .. } => IoError::Unavailable(format!(
            "{error}. S3 denies reading a missing object unless the caller also has s3:ListBucket"
        )),
        other => io_error(other),
    }
}

fn io_error(error: object_store::Error) -> IoError {
    match error {
        object_store::Error::NotFound { .. } => IoError::NotFound,
        object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. } => {
            IoError::Conflict
        }
        other => IoError::Unavailable(other.to_string()),
    }
}
