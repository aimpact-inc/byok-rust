use super::KeyStoreError;

#[derive(Debug)]
pub(super) enum Store {}

impl Store {
    pub fn open() -> Result<Self, KeyStoreError> {
        Err(KeyStoreError::Unavailable(
            "the Secret Service is not supported yet",
        ))
    }

    pub fn read(&self, _name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        match *self {}
    }

    pub fn write(&self, _name: &str, _secret: &[u8]) -> Result<(), KeyStoreError> {
        match *self {}
    }

    pub fn delete(&self, _name: &str) -> Result<(), KeyStoreError> {
        match *self {}
    }
}
