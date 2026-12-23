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

//! A program that rearranges the files of a filesystem store and a running
//! store exclude each other through a lock on the content directory.

#![cfg(unix)]

use std::fs::{File, TryLockError};

use nativelink_config::stores::FilesystemSpec;
use nativelink_error::{Code, Error};
use nativelink_macro::nativelink_test;
use nativelink_store::filesystem_store::{FileEntryImpl, FilesystemStore};
use nativelink_util::common::{DigestInfo, make_temp_path};
use nativelink_util::store_trait::StoreLike;
use pretty_assertions::assert_eq;

fn spec() -> FilesystemSpec {
    FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    }
}

#[nativelink_test]
async fn open_store_holds_a_shared_lock() -> Result<(), Error> {
    let spec = spec();
    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    let content = File::open(&spec.content_path)?;
    assert!(matches!(content.try_lock(), Err(TryLockError::WouldBlock)));
    // Stores of one process may share a directory.
    drop(FilesystemStore::<FileEntryImpl>::new(&spec).await?);
    drop(store);
    content
        .try_lock()
        .expect("a closed store leaves no lock behind");
    Ok(())
}

#[nativelink_test]
async fn store_does_not_open_while_its_directory_is_locked() -> Result<(), Error> {
    let spec = spec();
    drop(FilesystemStore::<FileEntryImpl>::new(&spec).await?);
    // Left alone: a store that opened would move it.
    let old_file = format!("{}/{}-1", spec.content_path, "0".repeat(64));
    std::fs::write(&old_file, "x")?;
    let new_folder = format!("{}/d2", spec.content_path);
    std::fs::remove_dir(&new_folder)?;
    let content = File::open(&spec.content_path)?;
    content.try_lock().expect("no store is open");
    let err = FilesystemStore::<FileEntryImpl>::new(&spec)
        .await
        .expect_err("the directory is locked");
    assert_eq!(err.code, Code::FailedPrecondition, "{err:?}");
    assert!(std::fs::exists(&old_file)?, "the store changed its files");
    assert!(!std::fs::exists(&new_folder)?, "the store created a folder");

    drop(content);
    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    assert_eq!(store.has(DigestInfo::new([0; 32], 1)).await?, Some(1));
    Ok(())
}
