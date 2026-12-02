use std::collections::BTreeMap;

use bytes::Bytes;
use fencelog_core::format::{
    CHUNK_HEADER_LEN, CHUNKS_DIR, MANIFEST_KEY, SEGMENT_HEADER_LEN, SEGMENTS_DIR,
};
use fencelog_core::{ChunkId, IoError, IoResult, Listed, Op, Response, SegmentId, Version};

/// A linearizable object store. Every operation takes effect atomically when applied.
#[derive(Default)]
pub struct SimStore {
    objects: BTreeMap<String, Object>,
    next_version: u64,
}

struct Object {
    body: Bytes,
    version: u64,
}

impl SimStore {
    pub fn apply(&mut self, op: &Op) -> IoResult {
        match op {
            Op::GetManifest => self.get(MANIFEST_KEY, usize::MAX),
            Op::PutManifest { body, expected } => {
                let current = self
                    .objects
                    .get(MANIFEST_KEY)
                    .map(|o| version_of(o.version));
                if current != *expected {
                    return Err(IoError::Conflict);
                }
                Ok(self.put(MANIFEST_KEY, body.clone()))
            }
            Op::GetSegmentHeader { segment } => self.get(&segment.key(), SEGMENT_HEADER_LEN),
            Op::GetSegment { segment } => self.get(&segment.key(), usize::MAX),
            Op::PutSegment { segment, body } => self.create(&segment.key(), body),
            Op::DeleteSegment { segment } => Ok(self.delete(&segment.key())),
            Op::GetChunkHeader { chunk } => self.get(&chunk.key(), CHUNK_HEADER_LEN),
            Op::GetChunk { chunk } => self.get(&chunk.key(), usize::MAX),
            Op::PutChunk { chunk, body } => self.create(&chunk.key(), body),
            Op::DeleteChunk { chunk } => Ok(self.delete(&chunk.key())),
            Op::ListSegments => Ok(self.list(SEGMENTS_DIR)),
            Op::ListChunks => Ok(self.list(CHUNKS_DIR)),
        }
    }

    pub(crate) fn manifest(&self) -> Option<&Bytes> {
        self.objects.get(MANIFEST_KEY).map(|o| &o.body)
    }

    pub(crate) fn segment(&self, segment: SegmentId) -> Option<&Bytes> {
        self.objects.get(&segment.key()).map(|o| &o.body)
    }

    pub(crate) fn segment_ids(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.objects
            .keys()
            .filter_map(|key| SegmentId::from_key(key))
    }

    pub(crate) fn chunk(&self, chunk: ChunkId) -> Option<&Bytes> {
        self.objects.get(&chunk.key()).map(|o| &o.body)
    }

    pub(crate) fn chunk_ids(&self) -> impl Iterator<Item = ChunkId> + '_ {
        self.objects.keys().filter_map(|key| ChunkId::from_key(key))
    }

    fn list(&self, dir: &str) -> Response {
        let prefix = format!("{dir}/");
        let listed = self
            .objects
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(key, object)| Listed {
                key: key.clone(),
                len: object.body.len() as u64,
            })
            .collect();
        Response {
            listed,
            ..Response::default()
        }
    }

    fn create(&mut self, key: &str, body: &Bytes) -> IoResult {
        if self.objects.contains_key(key) {
            return Err(IoError::Conflict);
        }
        Ok(self.put(key, body.clone()))
    }

    fn delete(&mut self, key: &str) -> Response {
        self.objects.remove(key);
        Response::default()
    }

    fn get(&self, key: &str, max_len: usize) -> IoResult {
        let object = self.objects.get(key).ok_or(IoError::NotFound)?;
        let len = object.body.len().min(max_len);
        Ok(Response {
            body: object.body.slice(..len),
            version: version_of(object.version),
            ..Response::default()
        })
    }

    fn put(&mut self, key: &str, body: Bytes) -> Response {
        self.next_version += 1;
        let version = self.next_version;
        self.objects
            .insert(key.to_owned(), Object { body, version });
        Response {
            version: version_of(version),
            ..Response::default()
        }
    }
}

fn version_of(version: u64) -> Version {
    Version {
        e_tag: Some(format!("\"{version}\"")),
        version: None,
    }
}
