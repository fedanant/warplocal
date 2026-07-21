//! Owner-only file-backed [`SecureStorage`] for builds that must not access a platform keychain.

use std::fs::OpenOptions;
use std::io::Write as _;
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::PathBuf;

use sha2::{Digest as _, Sha256};

use super::Error;

pub struct SecureStorage {
    service_name: String,
    storage_dir: PathBuf,
}

impl SecureStorage {
    pub fn new(service_name: &str, storage_dir: PathBuf) -> Self {
        Self {
            service_name: service_name.to_owned(),
            storage_dir,
        }
    }

    fn storage_file(&self, key: &str) -> PathBuf {
        let mut hasher = Sha256::new();
        hasher.update(self.service_name.as_bytes());
        hasher.update([0]);
        hasher.update(key.as_bytes());
        let digest = hasher.finalize();
        self.storage_dir.join(format!("{digest:x}"))
    }

    fn prepare_storage_dir(&self) -> Result<(), Error> {
        std::fs::create_dir_all(&self.storage_dir).map_err(|err| Error::Unknown(err.into()))?;
        let mut permissions = std::fs::metadata(&self.storage_dir)
            .map_err(|err| Error::Unknown(err.into()))?
            .permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(&self.storage_dir, permissions)
            .map_err(|err| Error::Unknown(err.into()))
    }

    fn map_read_error(err: std::io::Error) -> Error {
        if err.kind() == std::io::ErrorKind::NotFound {
            Error::NotFound
        } else {
            Error::Unknown(err.into())
        }
    }
}

impl super::SecureStorage for SecureStorage {
    fn write_value(&self, key: &str, value: &str) -> Result<(), Error> {
        self.prepare_storage_dir()?;
        let storage_file = self.storage_file(key);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&storage_file)
            .map_err(|err| Error::Unknown(err.into()))?;
        file.write_all(value.as_bytes())
            .map_err(|err| Error::Unknown(err.into()))?;
        let mut permissions = file
            .metadata()
            .map_err(|err| Error::Unknown(err.into()))?
            .permissions();
        permissions.set_mode(0o600);
        file.set_permissions(permissions)
            .map_err(|err| Error::Unknown(err.into()))
    }

    fn read_value(&self, key: &str) -> Result<String, Error> {
        std::fs::read_to_string(self.storage_file(key)).map_err(Self::map_read_error)
    }

    fn remove_value(&self, key: &str) -> Result<(), Error> {
        match std::fs::remove_file(self.storage_file(key)) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(Error::Unknown(err.into())),
        }
    }
}

#[cfg(test)]
#[path = "file_tests.rs"]
mod tests;
