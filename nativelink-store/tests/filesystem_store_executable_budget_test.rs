// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The disk space a filesystem store uses stays inside its configured budget:
//! executable copies are charged, a copy never outlives its blob, and a file
//! that cannot be deleted stops new allocations.

#![cfg(unix)]

use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::borrow::Cow;
use std::sync::Arc;

use bytes::Bytes;
use nativelink_config::stores::{EvictionPolicy, FilesystemSpec};
use nativelink_error::{Code, Error, ResultExt};
use nativelink_macro::nativelink_test;
use nativelink_store::filesystem_store::{
    DIGEST_FOLDER_V2, FileEntry, FileEntryImpl, FilesystemStore,
};
use nativelink_util::common::{DigestInfo, fs, make_temp_path};
use nativelink_util::health_utils::{HealthStatus, HealthStatusIndicator};
use nativelink_util::spawn;
use nativelink_util::store_trait::{StoreKey, StoreLike};
use pretty_assertions::assert_eq;
use tokio::io::AsyncReadExt;
use tokio::sync::oneshot;
use tokio::task::yield_now;

const VALUE1: &str = "0123456789";
const VALUE2: &str = "9876543210";

const fn digest(fill: u8) -> DigestInfo {
    DigestInfo::new([fill; 32], VALUE1.len() as u64)
}

fn spec(block_size: u64, max_bytes: usize, max_count: u64) -> FilesystemSpec {
    FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        block_size,
        eviction_policy: Some(EvictionPolicy {
            max_bytes,
            max_count,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn variant_path(spec: &FilesystemSpec, digest: &DigestInfo) -> String {
    format!("{}.exec/{DIGEST_FOLDER_V2}/{digest}", spec.content_path)
}

async fn assert_missing(path: &str) {
    let err = fs::metadata(path)
        .await
        .expect_err(&format!("{path} must not exist"));
    assert_eq!(err.code, Code::NotFound, "{path}: {err:?}");
}

fn used_bytes(store: &FilesystemStore) -> String {
    let snapshot = store.get_eviction_snapshot().to_string();
    snapshot
        .split(" (")
        .next()
        .expect("split yields one item")
        .to_string()
}

#[nativelink_test]
async fn executable_bytes_share_the_eviction_budget() -> Result<(), Error> {
    let (first, second, third) = (digest(1), digest(2), digest(3));
    // Each file takes 16 bytes of disk, so three of them fit.
    let store = FilesystemStore::<FileEntryImpl>::new(&spec(8, 49, 0)).await?;
    store.update_oneshot(first, VALUE1.into()).await?;
    store.update_oneshot(second, VALUE2.into()).await?;

    let source = store.get_executable_source(&first).await?;
    assert_eq!(fs::metadata(source.path()).await?.len(), 10);
    assert_eq!(used_bytes(&store), "Bytes: 48 of 49");
    assert_eq!(
        store.has(first).await?,
        Some(10),
        "the reported size is the blob's"
    );

    store.update_oneshot(third, VALUE1.into()).await?;
    assert_eq!(
        store.has(second).await?,
        None,
        "the executable copy must use up cache capacity"
    );
    assert_eq!(store.has(third).await?, Some(10));
    assert_eq!(used_bytes(&store), "Bytes: 48 of 49");

    // A hit, and a copy made again after its file went away, are not charged
    // a second time.
    store.get_executable_source(&first).await?;
    assert_eq!(used_bytes(&store), "Bytes: 48 of 49");
    fs::remove_file(source.path()).await?;
    store.get_executable_source(&first).await?;
    assert_eq!(used_bytes(&store), "Bytes: 48 of 49");

    // Removing the blob gives back both files' charge.
    assert!(
        store
            .get_evicting_map()
            .remove(&StoreKey::Digest(first))
            .await
    );
    assert_eq!(used_bytes(&store), "Bytes: 16 of 49");
    Ok(())
}

#[nativelink_test]
async fn executable_copy_that_does_not_fit_is_refused() -> Result<(), Error> {
    let spec = spec(1, 15, 0);
    let digest = digest(1);
    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let err = store
        .get_executable_source(&digest)
        .await
        .expect_err("the blob and its copy do not both fit");
    assert_eq!(err.code, Code::ResourceExhausted, "{err:?}");
    let variant = variant_path(&spec, &digest);
    assert_missing(&variant).await;
    assert_missing(&format!("{variant}.tmp")).await;
    Ok(())
}

#[nativelink_test]
async fn failed_executable_publish_leaves_no_file_and_no_charge() -> Result<(), Error> {
    let spec = spec(8, 100, 0);
    let digest = digest(1);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(&spec, |from, to| {
            if to.to_string_lossy().contains(".exec/") {
                return Err(std::io::ErrorKind::PermissionDenied.into());
            }
            std::fs::rename(from, to)
        })
        .await?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let variant = variant_path(&spec, &digest);
    for _ in 0..2 {
        store
            .get_executable_source(&digest)
            .await
            .expect_err("the publish is refused");
        assert_missing(&variant).await;
        assert_missing(&format!("{variant}.tmp")).await;
        assert_eq!(used_bytes(&store), "Bytes: 16 of 100");
    }
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        Bytes::from_static(VALUE1.as_bytes())
    );
    Ok(())
}

/// A copy published after its blob was evicted has no owner left to delete it,
/// so it must not stay on disk. The caller being canceled in the middle does
/// not change that.
#[nativelink_test(flavor = "multi_thread")]
async fn copy_of_an_evicted_blob_is_not_left_on_disk() -> Result<(), Error> {
    static PUBLISHING: AtomicBool = AtomicBool::new(false);
    static EVICTED: AtomicBool = AtomicBool::new(false);
    for cancel in [false, true] {
        PUBLISHING.store(false, Ordering::Release);
        EVICTED.store(false, Ordering::Release);
        let spec = spec(1, 0, 1);
        let (first, second) = (digest(1), digest(2));
        let store =
            FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(&spec, |from, to| {
                if to.to_string_lossy().contains(".exec/") {
                    PUBLISHING.store(true, Ordering::Release);
                    while !EVICTED.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                }
                std::fs::rename(from, to)
            })
            .await?;
        store.update_oneshot(first, VALUE1.into()).await?;

        let creator = Arc::clone(&store);
        let mut creation = Some(spawn!("create_variant", async move {
            creator.get_executable_source(&first).await
        }));
        while !PUBLISHING.load(Ordering::Acquire) {
            yield_now().await;
        }
        if cancel {
            drop(creation.take());
        }
        // Only one entry fits, so this evicts the first digest.
        store.update_oneshot(second, VALUE2.into()).await?;
        EVICTED.store(true, Ordering::Release);

        if let Some(creation) = creation {
            let err = creation
                .await
                .err_tip(|| "creation task failed")?
                .expect_err("the blob is gone, so the caller has to fetch it again");
            assert_eq!(err.code, Code::NotFound, "{err:?}");
        }
        // The canceled creation goes on. Its copy can be found until it sees
        // that the blob is gone.
        let err = tokio::time::timeout(Duration::from_mins(1), async {
            loop {
                match store.get_executable_source(&first).await {
                    Ok(_) => yield_now().await,
                    Err(err) => break err,
                }
            }
        })
        .await
        .err_tip(|| "the copy is still offered")?;
        assert_eq!(err.code, Code::NotFound, "{err:?}");
        assert_missing(&variant_path(&spec, &first)).await;
        assert_eq!(store.has(second).await?, Some(10));
    }
    Ok(())
}

#[nativelink_test]
async fn reader_from_before_a_restart_keeps_its_file_after_replacement() -> Result<(), Error> {
    let spec = spec(1, 0, 0);
    let digest = digest(1);
    FilesystemStore::<FileEntryImpl>::new(&spec)
        .await?
        .update_oneshot(digest, VALUE1.into())
        .await?;
    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    let old_entry = reopened.get_file_entry_for_digest(&digest).await?;
    reopened.update_oneshot(digest, VALUE2.into()).await?;
    let mut old_contents = String::new();
    old_entry
        .read_file_part(0, u64::MAX)
        .await?
        .read_to_string(&mut old_contents)
        .await?;
    assert_eq!(old_contents, VALUE1);
    assert_eq!(
        reopened.get_part_unchunked(digest, 0, None).await?,
        Bytes::from_static(VALUE2.as_bytes())
    );
    Ok(())
}

/// Cleaning up an evicted file must not touch the file of the same digest
/// uploaded since.
#[nativelink_test]
async fn late_cleanup_of_an_evicted_blob_spares_its_replacement() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&spec(1, 0, 1)).await?;
    let (first, second) = (digest(1), digest(2));
    store.update_oneshot(first, VALUE1.into()).await?;

    // While the path of the old file is in use, eviction cannot clean it up.
    let old_entry = store.get_file_entry_for_digest(&first).await?;
    let (in_use_tx, in_use_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let user = spawn!("user_of_the_old_file", async move {
        old_entry
            .get_file_path_locked(|_| async move {
                in_use_tx.send(()).unwrap();
                release_rx.await.unwrap();
                Ok(())
            })
            .await
    });
    in_use_rx.await.unwrap();
    let evicting_store = store.clone();
    let evicting = spawn!("evict", async move {
        evicting_store.update_oneshot(second, VALUE2.into()).await
    });
    while store.has(first).await?.is_some() {
        yield_now().await;
    }
    store.update_oneshot(first, VALUE1.into()).await?;

    release_tx.send(()).unwrap();
    user.await.unwrap()?;
    evicting.await.unwrap()?;
    store.has(first).await?.err_tip(|| "replacement evicted")?;
    assert_eq!(
        store.get_part_unchunked(first, 0, None).await?,
        Bytes::from_static(VALUE1.as_bytes())
    );
    Ok(())
}

/// An upload replaces an entry whose file something else has removed, and the
/// missing file does not count as one that cannot be deleted.
#[nativelink_test]
async fn upload_replaces_a_listed_blob_without_a_file() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&spec(1, 0, 0)).await?;
    store.update_oneshot(digest(1), VALUE1.into()).await?;
    let path = store
        .get_file_entry_for_digest(&digest(1))
        .await?
        .get_file_path_locked(|path| async move { Ok(path) })
        .await?;
    fs::remove_file(&path).await?;
    assert_eq!(
        store.has(digest(1)).await?,
        Some(VALUE1.len() as u64),
        "the store must still list the blob"
    );

    store.update_oneshot(digest(1), VALUE1.into()).await?;
    assert_eq!(
        store.get_part_unchunked(digest(1), 0, None).await?,
        Bytes::from_static(VALUE1.as_bytes())
    );
    store.update_oneshot(digest(2), VALUE2.into()).await
}

#[nativelink_test]
async fn file_that_cannot_be_deleted_stops_new_allocations_until_it_is_gone() -> Result<(), Error> {
    let spec = spec(1, 0, 0);
    let (failed, cached, fresh) = (digest(1), digest(2), digest(3));
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(&spec, |from, to| {
            let target = to.to_string_lossy();
            if target.contains(".exec/") && target.contains("01010101") {
                // A directory in place of the private copy makes unlink fail
                // for every user, root included.
                std::fs::remove_file(from)?;
                std::fs::create_dir(from)?;
                return Err(std::io::Error::other("injected publish failure"));
            }
            std::fs::rename(from, to)
        })
        .await?;
    store.update_oneshot(failed, VALUE1.into()).await?;
    store.update_oneshot(cached, VALUE2.into()).await?;
    store.get_executable_source(&cached).await?;
    store
        .get_executable_source(&failed)
        .await
        .expect_err("the publish fails, and so does removing the copy");

    assert!(logs_contain(
        "Unreclaimed filesystem allocation prevents new allocations"
    ));
    for _ in 0..2 {
        let err = store
            .update_oneshot(fresh, VALUE1.into())
            .await
            .expect_err("new uploads are refused");
        assert_eq!(err.code, Code::ResourceExhausted, "{err:?}");
        let err = store
            .get_executable_source(&failed)
            .await
            .expect_err("new executable copies are refused");
        assert!(
            matches!(err.code, Code::ResourceExhausted | Code::NotFound),
            "{err:?}"
        );
        // Evicting the blob does not bring the lost space back.
        store
            .get_evicting_map()
            .remove(&StoreKey::Digest(failed))
            .await;
    }
    // What is cached stays readable.
    assert_eq!(
        store.get_part_unchunked(cached, 0, None).await?,
        Bytes::from_static(VALUE2.as_bytes())
    );
    store.get_executable_source(&cached).await?;
    assert!(matches!(
        HealthStatusIndicator::check_health(&*store, Cow::Borrowed("test")).await,
        HealthStatus::Failed { .. }
    ));

    // Once the file can be deleted, the store recovers without a restart.
    let leftover = format!("{}.tmp", variant_path(&spec, &failed));
    std::fs::remove_dir(&leftover)?;
    tokio::time::timeout(Duration::from_mins(1), async {
        while store.update_oneshot(fresh, VALUE1.into()).await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .err_tip(|| "the store does not recover")?;
    assert!(matches!(
        HealthStatusIndicator::check_health(&*store, Cow::Borrowed("test")).await,
        HealthStatus::Ok { .. }
    ));
    Ok(())
}

/// Opening the store again also reclaims the file.
#[nativelink_test]
async fn reopened_store_reclaims_leftover_executable_copy() -> Result<(), Error> {
    let spec = spec(1, 0, 0);
    let (failed, fresh) = (digest(1), digest(3));
    drop(FilesystemStore::<FileEntryImpl>::new(&spec).await?);
    std::fs::write(format!("{}.tmp", variant_path(&spec, &failed)), VALUE1)?;

    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    assert_missing(&format!("{}.tmp", variant_path(&spec, &failed))).await;
    reopened.update_oneshot(fresh, VALUE1.into()).await?;
    reopened.get_executable_source(&fresh).await?;
    assert!(matches!(
        HealthStatusIndicator::check_health(&*reopened, Cow::Borrowed("test")).await,
        HealthStatus::Ok { .. }
    ));
    Ok(())
}

#[nativelink_test]
async fn temporary_that_cannot_be_deleted_keeps_the_store_closed() -> Result<(), Error> {
    let spec = spec(1, 0, 0);
    drop(FilesystemStore::<FileEntryImpl>::new(&spec).await?);
    // Unlinking a directory fails for every user, root included.
    let leftover = format!("{}/{DIGEST_FOLDER_V2}/leftover", spec.temp_path);
    std::fs::create_dir(&leftover)?;

    let err = FilesystemStore::<FileEntryImpl>::new(&spec)
        .await
        .expect_err("nothing counts the bytes of the leftover");
    assert!(
        err.messages
            .iter()
            .any(|m| m.contains("Failed to reclaim filesystem temporary during startup")),
        "{err:?}"
    );

    std::fs::remove_dir(&leftover)?;
    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    store.update_oneshot(digest(1), VALUE1.into()).await?;
    Ok(())
}
