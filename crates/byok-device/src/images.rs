//! The images that a user gives to an agent, as files that the agent can open.

use crate::blobs::{BlobError, Download};
use byok_wire::v9::common::{ImageMediaType, InputImage, InputImages};
use std::fs::File;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::task::spawn_blocking;
use uuid::Uuid;

/// The same as in the TypeScript SDK (`INPUT_IMAGE_MAX_BYTES` in `messages-common.ts:178`).
pub const MOST_IMAGE_BYTES: usize = 20 * 1024 * 1024;

/// For a session whose model sees images.
#[derive(Clone, Debug)]
pub struct Images {
    /// Those of the prompt.
    pub of_prompt: Option<InputImages>,
    blobs: Arc<dyn Download>,
    /// It goes away after the session, as [`UserInput::images`](byok_runtime::UserInput::images)
    /// wants.
    directory: PathBuf,
}

impl Images {
    /// `directory` belongs to the user alone.
    pub fn new(
        of_prompt: Option<InputImages>,
        blobs: Arc<dyn Download>,
        directory: PathBuf,
    ) -> Self {
        Self {
            of_prompt,
            blobs,
            directory,
        }
    }

    /// The path of a file for each image, in the same order.
    pub async fn files(&self, images: Option<&InputImages>) -> Result<Vec<PathBuf>, BlobError> {
        let mut files = Vec::new();
        for InputImage { blob, media_type } in images.into_iter().flat_map(|images| images.iter()) {
            let content = self.blobs.fetch(blob, MOST_IMAGE_BYTES).await?;
            let extension = match media_type {
                ImageMediaType::Png => "png",
                ImageMediaType::Jpeg => "jpg",
                ImageMediaType::Gif => "gif",
                ImageMediaType::Webp => "webp",
            };
            let name = format!("{}.{extension}", Uuid::new_v4());
            let path = self.directory.join(name);
            let file = path.clone();
            let written = spawn_blocking(move || File::create_new(file)?.write_all(&content));
            // The reason may name a path of the user.
            let lost = || BlobError::Unavailable("it cannot be stored".into());
            written.await.map_err(|_| lost())?.map_err(|_| lost())?;
            files.push(path);
        }
        Ok(files)
    }
}
