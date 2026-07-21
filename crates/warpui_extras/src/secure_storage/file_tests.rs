use std::os::unix::fs::PermissionsExt as _;

use super::SecureStorage;
use crate::secure_storage::{Error, SecureStorage as _};

#[test]
fn values_round_trip_without_platform_storage() {
    let temp_dir = tempfile::tempdir().unwrap();
    let storage = SecureStorage::new("dev.warp.Warp-Local", temp_dir.path().join("secrets"));

    storage.write_value("AiApiKeys", "secret").unwrap();

    assert_eq!(storage.read_value("AiApiKeys").unwrap(), "secret");
}

#[test]
fn storage_is_owner_only() {
    let temp_dir = tempfile::tempdir().unwrap();
    let storage_dir = temp_dir.path().join("secrets");
    let storage = SecureStorage::new("dev.warp.Warp-Local", storage_dir.clone());

    storage.write_value("AiApiKeys", "secret").unwrap();
    let file_mode = std::fs::read_dir(&storage_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .metadata()
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    let directory_mode = storage_dir.metadata().unwrap().permissions().mode() & 0o777;

    assert_eq!((directory_mode, file_mode), (0o700, 0o600));
}

#[test]
fn removed_value_is_reported_as_missing() {
    let temp_dir = tempfile::tempdir().unwrap();
    let storage = SecureStorage::new("dev.warp.Warp-Local", temp_dir.path().join("secrets"));
    storage.write_value("AiApiKeys", "secret").unwrap();

    storage.remove_value("AiApiKeys").unwrap();

    assert!(matches!(
        storage.read_value("AiApiKeys"),
        Err(Error::NotFound)
    ));
}
