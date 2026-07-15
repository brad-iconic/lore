// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT

use std::io::Read;
use std::path::Path;

use fastcdc::v2020::Normalization;
use fastcdc::v2020::StreamCDC;
use lore_error_set::prelude::*;
use zerocopy::IntoBytes;

use crate::FRAGMENT_SIZE_EXPECTED;
use crate::FRAGMENT_SIZE_MINIMUM;
use crate::FRAGMENT_SIZE_THRESHOLD;
use crate::concurrency::file_count_limit_acquire;
use crate::error::StorageError;
use crate::hash;
use crate::types::FragmentReference;
use crate::types::Hash;
use crate::types::VecBytes;

/// Hash and exact byte count produced by one read observation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservedFileHash {
    pub hash: Hash,
    pub size: u64,
}

fn hash_fragment_reference_list(mut references: Vec<FragmentReference>, content_size: u64) -> Hash {
    loop {
        if references.len() * std::mem::size_of::<FragmentReference>() <= FRAGMENT_SIZE_THRESHOLD {
            return hash::hash_slice(VecBytes(references).as_ref());
        }

        let references_per_chunk =
            FRAGMENT_SIZE_THRESHOLD / std::mem::size_of::<FragmentReference>();
        let mut parent = Vec::with_capacity(references.len().div_ceil(references_per_chunk));
        let mut chunk_content_offset = 0u64;

        for chunk_start in (0..references.len()).step_by(references_per_chunk) {
            let chunk_end = std::cmp::min(chunk_start + references_per_chunk, references.len());
            let chunk_content_end = if chunk_end < references.len() {
                references[chunk_end].offset_content
            } else {
                content_size
            };
            let chunk_content_size =
                chunk_content_end.saturating_sub(references[chunk_start].offset_content);
            parent.push(FragmentReference {
                hash: hash::hash_slice(references[chunk_start..chunk_end].as_bytes()),
                offset_content: chunk_content_offset,
            });
            chunk_content_offset += chunk_content_size;
        }

        references = parent;
    }
}

fn hash_reader_observed(reader: impl Read) -> Result<ObservedFileHash, StorageError> {
    let chunker = StreamCDC::with_level(
        reader,
        FRAGMENT_SIZE_MINIMUM as u32,
        FRAGMENT_SIZE_EXPECTED as u32,
        FRAGMENT_SIZE_THRESHOLD as u32,
        Normalization::Level1,
    );
    let mut references = Vec::new();
    let mut size = 0u64;
    let mut direct_hasher = Some(blake3::Hasher::new());

    for chunk in chunker {
        let chunk =
            chunk.map_err(|err| StorageError::internal_with_context(err, "streaming file hash"))?;
        let length = u64::try_from(chunk.length)
            .map_err(|err| StorageError::internal_with_context(err, "file hash chunk length"))?;
        size = size
            .checked_add(length)
            .ok_or_else(|| StorageError::internal("file hash byte count overflow"))?;
        if size <= FRAGMENT_SIZE_THRESHOLD as u64 {
            direct_hasher
                .as_mut()
                .expect("direct hasher exists below threshold")
                .update(&chunk.data);
        } else {
            direct_hasher = None;
        }
        references.push(FragmentReference {
            hash: hash::hash_slice(&chunk.data),
            offset_content: chunk.offset,
        });
    }

    let hash = match (size, references.as_slice()) {
        (0, _) => Hash::default(),
        (size, _) if size <= FRAGMENT_SIZE_THRESHOLD as u64 => direct_hasher
            .expect("direct hasher exists at or below threshold")
            .finalize()
            .as_bytes()
            .into(),
        (_, [only]) => only.hash,
        _ => hash_fragment_reference_list(references, size),
    };

    Ok(ObservedFileHash { hash, size })
}

/// Hash one filesystem observation through a single opened file handle.
pub async fn hash_file_observed(path: impl AsRef<Path>) -> Result<ObservedFileHash, StorageError> {
    let _count_permit = file_count_limit_acquire()
        .await
        .forward::<StorageError>("permit failed")?;
    let path = path.as_ref().to_path_buf();
    lore_base::lore_spawn_blocking!(move || {
        let file = std::fs::File::open(&path).map_err(|err| {
            StorageError::internal_with_context(err, &format!("open file: {}", path.display()))
        })?;
        let metadata = file.metadata().map_err(|err| {
            StorageError::internal_with_context(
                err,
                &format!("query open file metadata: {}", path.display()),
            )
        })?;
        if !metadata.is_file() {
            return Err(StorageError::internal(format!(
                "path is not a file: {}",
                path.display()
            )));
        }
        hash_reader_observed(file)
    })
    .await
    .map_err(|err| StorageError::internal_with_context(err, "file hash task"))?
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::Cursor;
    use std::io::Seek;
    use std::io::SeekFrom;
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::Barrier;

    use super::*;
    use crate::fragment_engine::write_fragmented;
    use crate::fragment_engine::write_fragmentlist;
    use crate::immutable_store::ImmutableStore;
    use crate::local::immutable_store::ImmutableStoreSettings;
    use crate::local::immutable_store::LocalImmutableStore;
    use crate::options::WriteOptions;
    use crate::test_util::TempDir;
    use crate::types::Context;
    use crate::types::Partition;
    use bytes::Bytes;

    async fn make_test_store() -> (TempDir, Arc<dyn ImmutableStore>) {
        let dir = TempDir::new("lore-storage-stream-hash-store-");
        let store = LocalImmutableStore::new(
            Some(PathBuf::from(dir.as_ref())),
            ImmutableStoreSettings::default(),
        )
        .await
        .expect("create test store");
        (dir, store)
    }

    fn deterministic_bytes(size: usize, seed: u64) -> Vec<u8> {
        let mut state = seed;
        (0..size)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    async fn full_buffer_hash(store: Arc<dyn ImmutableStore>, content: &[u8]) -> Hash {
        if content.is_empty() {
            return Hash::default();
        }
        if content.len() <= FRAGMENT_SIZE_THRESHOLD {
            return hash::hash_slice(content);
        }
        write_fragmented(
            store,
            Partition::from([0xA1; 16]),
            Context::from([0xB2; 16]),
            Bytes::copy_from_slice(content),
            WriteOptions::default(),
            true,
            None,
            None,
        )
        .await
        .expect("full-buffer reference hash")
        .0
        .hash
    }

    #[test]
    fn empty_stream_returns_zero_hash_and_exact_zero_size() {
        let observed =
            hash_reader_observed(Cursor::new(Vec::<u8>::new())).expect("empty stream hash");

        assert!(observed.hash.is_zero());
        assert_eq!(observed.size, 0);
    }

    #[tokio::test]
    async fn streaming_matches_full_buffer_lore_hash_at_boundaries_and_large_inputs() {
        let (_dir, store) = make_test_store().await;
        let fixtures = [
            deterministic_bytes(1, 1),
            deterministic_bytes(FRAGMENT_SIZE_THRESHOLD - 1, 2),
            deterministic_bytes(FRAGMENT_SIZE_THRESHOLD, 3),
            deterministic_bytes(FRAGMENT_SIZE_THRESHOLD + 1, 4),
            deterministic_bytes(4 * 1024 * 1024 + 137, 5),
            deterministic_bytes(7 * 1024 * 1024 + 911, 0xC0FFEE),
        ];

        for content in fixtures {
            let expected = full_buffer_hash(store.clone(), &content).await;
            let observed = hash_reader_observed(Cursor::new(&content)).expect("streaming hash");
            assert_eq!(observed.hash, expected, "size {}", content.len());
            assert_eq!(observed.size, content.len() as u64);
        }
    }

    #[tokio::test]
    async fn fixed_seed_pseudorandom_streams_match_full_buffer_lore_hash() {
        let (_dir, store) = make_test_store().await;
        let fixtures = [
            (FRAGMENT_SIZE_MINIMUM - 1, 0x7A11_CE01),
            (FRAGMENT_SIZE_MINIMUM, 0x7A11_CE02),
            (FRAGMENT_SIZE_EXPECTED - 1, 0x7A11_CE03),
            (FRAGMENT_SIZE_EXPECTED, 0x7A11_CE04),
            (FRAGMENT_SIZE_THRESHOLD + 17, 0x7A11_CE05),
            (5 * 1024 * 1024 + 333, 0x7A11_CE06),
        ];

        for (size, seed) in fixtures {
            let content = deterministic_bytes(size, seed);

            let expected = full_buffer_hash(store.clone(), &content).await;
            let observed = hash_reader_observed(Cursor::new(&content)).expect("streaming hash");

            assert_eq!(observed.hash, expected, "seed {seed:#x}, size {size}");
            assert_eq!(observed.size, size as u64, "seed {seed:#x}");
        }
    }

    #[tokio::test]
    async fn recursive_fragment_list_component_matches_existing_lore_algorithm() {
        let (_dir, store) = make_test_store().await;
        let references_per_chunk =
            FRAGMENT_SIZE_THRESHOLD / std::mem::size_of::<FragmentReference>();
        let references: Vec<_> = (0..=references_per_chunk)
            .map(|index| FragmentReference {
                hash: hash::hash_slice(&(index as u64).to_le_bytes()),
                offset_content: (index * 17) as u64,
            })
            .collect();
        let content_size = references.len() as u64 * 17;
        let expected = write_fragmentlist(
            store,
            Partition::from([0xC3; 16]),
            Context::from([0xD4; 16]),
            Bytes::from_owner(VecBytes(references.clone())),
            content_size as usize,
            WriteOptions::default(),
            true,
            None,
            None,
        )
        .await
        .expect("existing recursive fragment-list hash")
        .0
        .hash;

        assert_eq!(
            hash_fragment_reference_list(references, content_size),
            expected
        );
    }

    #[test]
    fn exact_size_and_hash_follow_bytes_read_not_an_earlier_size() {
        let content = deterministic_bytes(FRAGMENT_SIZE_THRESHOLD - 123, 0x1234);
        let earlier_size = content.len() as u64 + 8192;

        let observed = hash_reader_observed(Cursor::new(&content)).expect("streaming hash");

        assert_ne!(observed.size, earlier_size);
        assert_eq!(observed.size, content.len() as u64);
        assert_eq!(observed.hash, hash::hash_slice(&content));
    }

    #[test]
    fn barrier_controlled_reader_reports_the_exact_sequence_it_returned() {
        struct BarrierReader {
            first: Cursor<Vec<u8>>,
            second: Cursor<Vec<u8>>,
            before_second: Arc<Barrier>,
            reading_second: bool,
        }

        impl Read for BarrierReader {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                if !self.reading_second {
                    let read = self.first.read(buffer)?;
                    if read != 0 {
                        return Ok(read);
                    }
                    self.reading_second = true;
                    self.before_second.wait();
                }
                self.second.read(buffer)
            }
        }

        let first = deterministic_bytes(73_111, 0xA11CE);
        let second = deterministic_bytes(91_337, 0xB0B);
        let mut exact_sequence = first.clone();
        exact_sequence.extend_from_slice(&second);
        let before_second = Arc::new(Barrier::new(2));
        let reader = BarrierReader {
            first: Cursor::new(first),
            second: Cursor::new(second),
            before_second: before_second.clone(),
            reading_second: false,
        };

        let hashing = std::thread::spawn(move || {
            hash_reader_observed(reader).expect("barrier-controlled stream hash")
        });
        before_second.wait();
        let observed = hashing.join().expect("hash thread");

        assert_eq!(observed.size, exact_sequence.len() as u64);
        assert_eq!(observed.hash, hash::hash_slice(&exact_sequence));
    }

    #[tokio::test]
    async fn open_handle_observes_safe_truncation_growth_and_overwrite_cases() {
        let dir = TempDir::new("lore-storage-stream-hash-mutations-");
        let path = PathBuf::from(dir.as_ref()).join("asset.bin");
        let large = deterministic_bytes(2 * 1024 * 1024, 10);
        std::fs::write(&path, &large).expect("write large fixture");

        let opened = std::fs::File::open(&path).expect("open before large-to-empty");
        OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open truncate target")
            .set_len(0)
            .expect("truncate to empty");
        let observed = hash_reader_observed(opened).expect("hash truncated empty file");
        assert_eq!(
            observed,
            ObservedFileHash {
                hash: Hash::default(),
                size: 0
            }
        );

        std::fs::write(&path, &large).expect("restore large fixture");
        let opened = std::fs::File::open(&path).expect("open before large-to-small");
        let small = &large[..1024];
        std::fs::write(&path, small).expect("replace with small content");
        let observed = hash_reader_observed(opened).expect("hash truncated small file");
        assert_eq!(observed.size, small.len() as u64);
        assert_eq!(observed.hash, hash::hash_slice(small));

        std::fs::write(&path, small).expect("write small fixture");
        let opened = std::fs::File::open(&path).expect("open before small-to-large");
        std::fs::write(&path, &large).expect("grow to large content");
        let observed = hash_reader_observed(opened).expect("hash grown file");
        assert_eq!(observed.size, large.len() as u64);
        assert_eq!(
            observed.hash,
            full_buffer_hash(make_test_store().await.1, &large).await
        );

        let original = deterministic_bytes(512 * 1024, 11);
        let replacement = deterministic_bytes(original.len(), 12);
        std::fs::write(&path, &original).expect("write original fixture");
        let opened = std::fs::File::open(&path).expect("open before restored-size write");
        {
            let mut writer = OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("open restored-size writer");
            writer.set_len(17).expect("change size");
            writer
                .set_len(replacement.len() as u64)
                .expect("restore size");
            writer.seek(SeekFrom::Start(0)).expect("seek writer");
            writer.write_all(&replacement).expect("write replacement");
        }
        let observed = hash_reader_observed(opened).expect("hash size-restored write");
        assert_eq!(observed.size, replacement.len() as u64);
        assert_eq!(
            observed.hash,
            full_buffer_hash(make_test_store().await.1, &replacement).await
        );

        std::fs::write(&path, &original).expect("write same-size original");
        let opened = std::fs::File::open(&path).expect("open before same-size overwrite");
        std::fs::write(&path, &replacement).expect("same-size overwrite");
        let observed = hash_reader_observed(opened).expect("hash same-size overwrite");
        assert_eq!(observed.size, replacement.len() as u64);
        assert_eq!(
            observed.hash,
            full_buffer_hash(make_test_store().await.1, &replacement).await
        );
    }

    #[tokio::test]
    async fn public_file_hash_rejects_directories_with_a_normal_error() {
        let dir = TempDir::new("lore-storage-stream-hash-directory-");

        hash_file_observed(dir.as_ref())
            .await
            .expect_err("directory must not hash as a file");
    }

    #[test]
    fn replacing_the_path_does_not_redirect_an_open_file_handle() {
        let dir = TempDir::new("lore-storage-stream-hash-replace-");
        let path = PathBuf::from(dir.as_ref()).join("asset.bin");
        let original = deterministic_bytes(1024 * 1024, 0x1111);
        let replacement = deterministic_bytes(1024 * 1024, 0x2222);
        std::fs::write(&path, &original).expect("write original path");
        let opened = std::fs::File::open(&path).expect("open original handle");

        std::fs::remove_file(&path).expect("unlink original path");
        std::fs::write(&path, &replacement).expect("install replacement path");

        let observed = hash_reader_observed(opened).expect("hash original open handle");
        let replacement_observed =
            hash_reader_observed(std::fs::File::open(&path).expect("open replacement handle"))
                .expect("hash replacement handle");
        assert_eq!(observed.size, original.len() as u64);
        assert_ne!(observed.hash, replacement_observed.hash);
    }
}
