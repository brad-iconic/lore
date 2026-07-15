// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::cmp::min;
use std::sync::Arc;

use bytes::Bytes;
use lore_transport::StorageSession;
use tokio::task::JoinSet;
use zerocopy::FromZeros;

use crate::compress::FRAGMENT_SIZE_THRESHOLD;
use crate::concurrency::FRAGMENT_SIZE_EXPECTED;
use crate::concurrency::FRAGMENT_SIZE_MINIMUM;
use crate::error::StorageError;
use crate::fragment_flags::FragmentFlags;
use crate::hash;
use crate::immutable_store::ImmutableStore;
use crate::options::WriteOptions;
use crate::typed_bytes::TypedBytes;
use crate::types::Address;
use crate::types::Context;
use crate::types::Fragment;
use crate::types::FragmentReference;
use crate::types::Partition;
use crate::types::VecBytes;
use crate::write::store_fragment;

type FragmentTaskResult = Result<(usize, usize, Address), StorageError>;

async fn collect_fragment_references(
    mut tasks: JoinSet<FragmentTaskResult>,
) -> Result<Vec<FragmentReference>, StorageError> {
    let mut references = vec![FragmentReference::default(); tasks.len()];
    let mut failure = None;

    while let Some(result) = tasks.join_next().await {
        match result
            .map_err(|err| StorageError::internal_with_context(err, "task failure"))
            .and_then(|result| result)
        {
            Ok((chunk_index, chunk_content_offset, chunk_address)) => {
                references[chunk_index] = FragmentReference {
                    hash: chunk_address.hash,
                    offset_content: chunk_content_offset as u64,
                };
            }
            Err(err) => {
                failure = failure.or(Some(err));
            }
        }
    }

    if let Some(err) = failure {
        Err(err)
    } else {
        Ok(references)
    }
}

/// Splits content into fragments using `FastCDC` and stores them via
/// [`store_fragment`].
///
/// For each chunk the function calls [`store_fragment`] directly with the
/// provided store, partition, and optional remote session. This replaces the
/// previous closure-based `store_fn` pattern.
#[allow(clippy::too_many_arguments)]
pub async fn write_fragmented(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    buffer: Bytes,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<crate::write_tracker::WriteTracker>>,
) -> Result<(Address, Fragment), StorageError> {
    if buffer.is_empty() {
        return Ok((
            Address {
                context,
                hash: crate::Hash::new_zeroed(),
            },
            Fragment::new_zeroed(),
        ));
    }

    // Raw data, use content defined chunking with FastCDC
    let size = buffer.len();
    let mut chunk_offset = 0usize;
    let mut tasks = JoinSet::<FragmentTaskResult>::new();
    let mut chunk_index = 0usize;

    let chunker = Arc::new({
        // SAFETY: we await on all spawned tasks using this chunker before buffer
        // is dropped, so the lifetime will not escape the scope of the buffer.
        let buffer: &[u8] = unsafe { extend_lifetime(buffer.as_ref()) };
        fastcdc::v2020::FastCDC::with_level(
            buffer,
            FRAGMENT_SIZE_MINIMUM as u32,
            FRAGMENT_SIZE_EXPECTED as u32,
            FRAGMENT_SIZE_THRESHOLD as u32,
            fastcdc::v2020::Normalization::Level1,
        )
    });

    lore_base::lore_trace!(
        "Write and fragment buffer to immutable store: {size} bytes representing {size} bytes (flags {flags:?})",
    );
    while chunk_offset < size {
        let chunk_remain = size - chunk_offset;
        let chunk_end = if flags.fixed_size_chunk > 0 {
            chunk_offset + std::cmp::min(flags.fixed_size_chunk, chunk_remain)
        } else {
            // FastCDC chunking is CPU-bound (rolling hash over the buffer).
            // Run it on the shared compute pool alongside compression so it
            // doesn't contend with blocking IO on tokio's blocking pool.
            let chunker = chunker.clone();
            // The chunker borrows `buffer` via a forged `'static` slice (see
            // `extend_lifetime` above). The rayon task is detached and is not
            // cancelled if this future is dropped at the `rx.await` below, so
            // we must keep the buffer allocation alive for the whole task.
            // `Bytes::clone` bumps the refcount with a stable data pointer,
            // guaranteeing the slice stays valid until the task finishes.
            let buffer_guard = buffer.clone();
            let (tx, rx) = tokio::sync::oneshot::channel();
            lore_base::runtime::compute_pool().spawn(move || {
                let _ = tx.send(chunker.cut(chunk_offset, chunk_remain));
                drop(buffer_guard);
            });
            let (_, chunk_end) = rx
                .await
                .map_err(|e| StorageError::internal_with_context(e, "chunker task failed"))?;
            chunk_end
        };
        let chunk_size = chunk_end - chunk_offset;
        let chunk_buffer = buffer.slice(chunk_offset..(chunk_offset + chunk_size));

        let fragment = Fragment {
            flags: flags.into(),
            size_payload: chunk_size as u32,
            size_content: chunk_size as u64,
        };

        if chunk_offset == 0 && chunk_size == size {
            // Everything was put in a single fragment
            let chunk_buffer = if flags.clone_buffer {
                Bytes::copy_from_slice(chunk_buffer.as_ref())
            } else {
                chunk_buffer
            };
            let hash = hash::hash_slice(chunk_buffer.as_ref());
            let permit =
                crate::concurrency::acquire_fragment_memory_permit(chunk_buffer.len()).await;
            let result = store_fragment(
                store,
                partition,
                Address { context, hash },
                fragment,
                chunk_buffer,
                flags.local_cache_priority,
                remote_session,
                tracker,
                permit,
            )
            .await?;
            return Ok((result.address, result.fragment));
        }

        let store = store.clone();
        let session = remote_session.clone();
        let task_tracker = tracker.clone();
        lore_base::lore_spawn!(tasks, async move {
            let chunk_buffer = if flags.clone_buffer {
                Bytes::copy_from_slice(chunk_buffer.as_ref())
            } else {
                chunk_buffer
            };
            let hash = hash::hash_slice(chunk_buffer.as_ref());
            let chunk_address = if hash_only {
                Address { context, hash }
            } else {
                let permit =
                    crate::concurrency::acquire_fragment_memory_permit(chunk_buffer.len()).await;
                let result = store_fragment(
                    store,
                    partition,
                    Address { context, hash },
                    fragment,
                    chunk_buffer,
                    flags.local_cache_priority,
                    session,
                    task_tracker,
                    permit,
                )
                .await?;
                result.address
            };
            Ok((chunk_index, chunk_offset, chunk_address))
        });

        chunk_offset += chunk_size;
        chunk_index += 1;
    }
    drop(chunker);
    drop(buffer);

    let list = collect_fragment_references(tasks).await?;

    // This never needs to be cloned, it's a unique immutable buffer
    let mut flags = flags;
    flags.clone_buffer = false;

    write_fragmentlist(
        store,
        partition,
        context,
        Bytes::from_owner(VecBytes(list)),
        size,
        flags,
        hash_only,
        remote_session,
        tracker,
    )
    .await
}

/// Helper function to write a list of fragment references
#[allow(clippy::too_many_arguments)]
async fn write_fragmentlist_impl(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    buffer: Bytes,
    content_size: usize,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<crate::write_tracker::WriteTracker>>,
) -> Result<(Address, Fragment), StorageError> {
    let size = buffer.len();

    if size <= FRAGMENT_SIZE_THRESHOLD {
        let hash = hash::hash_slice(buffer.as_ref());
        let fragment = Fragment {
            flags: flags.as_u32() | FragmentFlags::PayloadFragmented,
            size_payload: size as u32,
            size_content: content_size as u64,
        };
        if hash_only {
            Ok((Address { context, hash }, fragment))
        } else {
            let permit = crate::concurrency::acquire_fragment_memory_permit(buffer.len()).await;
            let result = store_fragment(
                store,
                partition,
                Address { context, hash },
                fragment,
                buffer,
                true, /* Fragment lists have local priority */
                remote_session,
                tracker,
                permit,
            )
            .await?;
            Ok((result.address, result.fragment))
        }
    } else {
        // Fixed size chunking for fragment list
        let mut tasks = JoinSet::<FragmentTaskResult>::new();
        let mut chunk_index = 0usize;
        let mut chunk_offset = 0;
        let mut chunk_content_offset = 0;

        let max_fragment_ref_count =
            FRAGMENT_SIZE_THRESHOLD / std::mem::size_of::<FragmentReference>();
        let max_chunk_size = std::mem::size_of::<FragmentReference>() * max_fragment_ref_count;

        let buffer = buffer.to_aligned::<FragmentReference>();
        let fragment_references = buffer.as_type_slice::<FragmentReference>();

        while chunk_offset < size {
            let chunk_size = min(size - chunk_offset, max_chunk_size);
            let chunk_buffer = buffer.slice(chunk_offset..(chunk_offset + chunk_size));

            let chunk_fragment_ref_index = chunk_offset / std::mem::size_of::<FragmentReference>();
            let next_fragment_ref_index =
                chunk_fragment_ref_index + (chunk_size / std::mem::size_of::<FragmentReference>());

            let chunk_content_size = if chunk_offset + chunk_size < size {
                fragment_references[next_fragment_ref_index].offset_content as usize
            } else {
                content_size
            } - fragment_references[chunk_fragment_ref_index]
                .offset_content as usize;

            let fragment = Fragment {
                flags: flags.as_u32() | FragmentFlags::PayloadFragmented,
                size_payload: chunk_size as u32,
                size_content: chunk_content_size as u64,
            };

            let store = store.clone();
            let session = remote_session.clone();
            let task_tracker = tracker.clone();
            lore_base::lore_spawn!(tasks, async move {
                let hash = hash::hash_slice(chunk_buffer.as_ref());
                let chunk_address = if hash_only {
                    Address { context, hash }
                } else {
                    let permit =
                        crate::concurrency::acquire_fragment_memory_permit(chunk_buffer.len())
                            .await;
                    let result = store_fragment(
                        store,
                        partition,
                        Address { context, hash },
                        fragment,
                        chunk_buffer,
                        flags.local_cache_priority,
                        session,
                        task_tracker,
                        permit,
                    )
                    .await?;
                    result.address
                };
                Ok((chunk_index, chunk_content_offset, chunk_address))
            });

            chunk_content_offset += chunk_content_size;
            chunk_offset += chunk_size;
            chunk_index += 1;
        }
        drop(buffer);

        let list = collect_fragment_references(tasks).await?;
        let buffer = Bytes::from_owner(VecBytes(list));

        write_fragmentlist(
            store,
            partition,
            context,
            buffer,
            content_size,
            flags,
            hash_only,
            remote_session,
            tracker,
        )
        .await
    }
}

/// Helper function to enforce compiler breaking the async recursion chain
/// and pinning the future on heap allocation.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub fn write_fragmentlist(
    store: Arc<dyn ImmutableStore>,
    partition: Partition,
    context: Context,
    buffer: Bytes,
    content_size: usize,
    flags: WriteOptions,
    hash_only: bool,
    remote_session: Option<Arc<StorageSession>>,
    tracker: Option<Arc<crate::write_tracker::WriteTracker>>,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(Address, Fragment), StorageError>> + Send>,
> {
    Box::pin(write_fragmentlist_impl(
        store,
        partition,
        context,
        buffer,
        content_size,
        flags,
        hash_only,
        remote_session,
        tracker,
    ))
}

/// Unsafe extension of lifetime. Caller must guarantee the reference outlives
/// all uses. Used for `FastCDC`'s borrow of the buffer slice.
pub(crate) unsafe fn extend_lifetime<T>(data: &T) -> &'static T
where
    T: ?Sized,
{
    unsafe { &*(data as *const T) }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use zerocopy::FromZeros;
    use zerocopy::IntoBytes;

    use super::*;
    use crate::local::immutable_store::ImmutableStoreSettings;
    use crate::local::immutable_store::LocalImmutableStore;
    use crate::test_util::TempDir;

    async fn make_test_store() -> (TempDir, Arc<dyn ImmutableStore>) {
        let dir = TempDir::new("lore-storage-fragment-engine-test-");
        let store = LocalImmutableStore::new(
            Some(PathBuf::from(dir.as_ref())),
            ImmutableStoreSettings::default(),
        )
        .await
        .expect("create test store");
        (dir, store)
    }

    #[tokio::test]
    async fn collecting_zero_fragment_tasks_returns_an_initialized_empty_list() {
        let tasks = JoinSet::<FragmentTaskResult>::new();

        let references = collect_fragment_references(tasks)
            .await
            .expect("zero tasks must return normally");

        assert!(references.is_empty());
    }

    #[tokio::test]
    async fn fragment_task_failure_is_normal_and_still_joins_every_task() {
        let completed = Arc::new(AtomicUsize::new(0));
        let mut tasks = JoinSet::<FragmentTaskResult>::new();
        lore_base::lore_spawn!(tasks, async {
            Err(StorageError::internal("expected task failure"))
        });
        for chunk_index in [0, 2] {
            let completed = completed.clone();
            lore_base::lore_spawn!(tasks, async move {
                tokio::task::yield_now().await;
                completed.fetch_add(1, Ordering::SeqCst);
                Ok((
                    chunk_index,
                    chunk_index * 64,
                    Address {
                        context: Context::from([0x91; 16]),
                        hash: hash::hash_slice(&[chunk_index as u8]),
                    },
                ))
            });
        }

        let error = collect_fragment_references(tasks)
            .await
            .expect_err("one task is expected to fail");

        assert!(format!("{error:?}").contains("expected task failure"));
        assert_eq!(completed.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn empty_fragmented_input_returns_zero_sentinel() {
        let (_dir, store) = make_test_store().await;
        let context = Context::from([0x11; 16]);

        let (address, fragment) = write_fragmented(
            store,
            Partition::from([0x22; 16]),
            context,
            Bytes::new(),
            WriteOptions::default(),
            true,
            None,
            None,
        )
        .await
        .expect("empty input must return normally");

        assert_eq!(
            address,
            Address {
                context,
                hash: crate::Hash::new_zeroed()
            }
        );
        assert_eq!(fragment, Fragment::new_zeroed());
    }

    #[tokio::test]
    async fn stable_single_fragment_retains_content_address_and_metadata() {
        let (_dir, store) = make_test_store().await;
        let content = Bytes::from_static(b"typed fragment buffers stay content compatible");
        let expected_hash = hash::hash_slice(&content);

        let (address, fragment) = write_fragmented(
            store,
            Partition::from([0x33; 16]),
            Context::from([0x44; 16]),
            content.clone(),
            WriteOptions::default(),
            false,
            None,
            None,
        )
        .await
        .expect("single-fragment write");

        assert_eq!(address.hash, expected_hash);
        assert_eq!(
            address.hash.to_string(),
            "db2c80ab2ab1bd627b4741e62f8ce33acedac338499946645ad0d9d35251e123"
        );
        assert_eq!(fragment.size_content, content.len() as u64);
        assert_eq!(fragment.flags & FragmentFlags::PayloadFragmented.bits(), 0);
    }

    #[tokio::test]
    async fn stable_multi_fragment_retains_order_offsets_address_and_metadata() {
        let (_dir, store) = make_test_store().await;
        let content: Vec<u8> = (0..200).map(|index| index as u8).collect();
        let chunk_size = 64;
        let mut references = Vec::new();
        for offset in (0..content.len()).step_by(chunk_size) {
            let end = min(offset + chunk_size, content.len());
            references.push(FragmentReference {
                hash: hash::hash_slice(&content[offset..end]),
                offset_content: offset as u64,
            });
        }
        let expected_payload = VecBytes(references);
        let expected_hash = hash::hash_slice(expected_payload.as_ref());

        let (address, fragment) = write_fragmented(
            store,
            Partition::from([0x55; 16]),
            Context::from([0x66; 16]),
            Bytes::from(content.clone()),
            WriteOptions::default().with_fixed_size_chunk(chunk_size),
            true,
            None,
            None,
        )
        .await
        .expect("multi-fragment hash");

        assert_eq!(address.hash, expected_hash);
        assert_eq!(
            fragment.size_payload as usize,
            expected_payload.as_ref().len()
        );
        assert_eq!(fragment.size_content as usize, content.len());
        assert_ne!(fragment.flags & FragmentFlags::PayloadFragmented.bits(), 0);
    }

    #[tokio::test]
    async fn recursively_fragmented_reference_list_retains_exact_structure_and_address() {
        let (_dir, store) = make_test_store().await;
        let references_per_chunk =
            FRAGMENT_SIZE_THRESHOLD / std::mem::size_of::<FragmentReference>();
        let references: Vec<_> = (0..=references_per_chunk)
            .map(|index| FragmentReference {
                hash: hash::hash_slice(&(index as u64).to_le_bytes()),
                offset_content: (index * 10) as u64,
            })
            .collect();
        let content_size = references.len() * 10;
        let serialized = VecBytes(references.clone());
        let first_payload_size = references_per_chunk * std::mem::size_of::<FragmentReference>();
        let top_references = vec![
            FragmentReference {
                hash: hash::hash_slice(&serialized.as_ref()[..first_payload_size]),
                offset_content: 0,
            },
            FragmentReference {
                hash: hash::hash_slice(&serialized.as_ref()[first_payload_size..]),
                offset_content: references_per_chunk as u64 * 10,
            },
        ];
        let expected_top_payload = VecBytes(top_references);

        let (address, fragment) = write_fragmentlist(
            store,
            Partition::from([0x77; 16]),
            Context::from([0x88; 16]),
            Bytes::from_owner(serialized),
            content_size,
            WriteOptions::default(),
            true,
            None,
            None,
        )
        .await
        .expect("recursive fragment-list hash");

        assert_eq!(
            address.hash,
            hash::hash_slice(expected_top_payload.as_ref())
        );
        assert_eq!(
            address.hash.to_string(),
            "6c4d1b65e2cf9194abc5d96eec4ed40a426c7fe2bd774ba418c547d7e69c8014"
        );
        assert_eq!(
            fragment.size_payload as usize,
            expected_top_payload.as_ref().len()
        );
        assert_eq!(fragment.size_content as usize, content_size);
        assert_ne!(fragment.flags & FragmentFlags::PayloadFragmented.bits(), 0);
    }

    #[test]
    fn representative_fragment_reference_bytes_match_repr_c_into_bytes() {
        let reference = FragmentReference {
            hash: crate::Hash::from([0xAB; 32]),
            offset_content: 0x0102_0304_0506_0708,
        };
        let serialized = VecBytes(vec![reference]);

        assert_eq!(serialized.as_ref(), reference.as_bytes());
        assert_eq!(
            serialized.as_ref(),
            &[
                0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB,
                0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB, 0xAB,
                0xAB, 0xAB, 0xAB, 0xAB, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01,
            ]
        );
    }
}
