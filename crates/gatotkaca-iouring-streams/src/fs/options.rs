//! How to open a file.

use std::{io, path::Path};

use gatotkaca_iouring_core::{fs, ring::Handle};

use super::{File, file::uninterrupted};

/// The options of [`std::fs::OpenOptions`] and its `OpenOptionsExt`, with the same rules: see [`fs::OpenOptions`], which this is.
///
/// The file is closed on `exec`, as there, unless the setting
/// [`open_close_on_exec`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.open_close_on_exec) is off.
#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    options: fs::OpenOptions,
    /// As in there, which does not tell.
    truncate: bool,
}

macro_rules! options {
    ($($(#[$doc:meta])* $name:ident: $ty:ty),* $(,)?) => {$(
        $(#[$doc])*
        pub fn $name(&mut self, $name: $ty) -> &mut Self {
            self.options = self.options.clone().$name($name);
            self
        }
    )*};
}

impl OpenOptions {
    /// Nothing set: choose at least one of read, write and append.
    pub fn new() -> Self {
        Self::default()
    }

    options! {
        /// Allow reads.
        read: bool,
        /// Allow writes.
        write: bool,
        /// Allow writes, all of them at the end.
        append: bool,
        /// Create the file if it is not there. Needs `write` or `append`.
        create: bool,
        /// Create the file, and fail if something is there.
        create_new: bool,
        /// The permissions of a file that is created, less the process's umask. 0o666 unless set.
        mode: u32,
        /// More `O_*` flags. The access mode in them is ignored.
        custom_flags: i32,
    }

    /// Empty the file. Needs `write`.
    pub fn truncate(&mut self, truncate: bool) -> &mut Self {
        self.options = self.options.clone().truncate(truncate);
        self.truncate = truncate;
        self
    }

    pub(super) fn truncates(&self) -> bool {
        self.truncate
    }

    /// Open the file at `path`, as [`std::fs::OpenOptions::open`].
    pub async fn open(&self, ring: &Handle, path: impl AsRef<Path>) -> io::Result<File> {
        uninterrupted(|| fs::open(ring, &path, &self.options)).await.map(|fd| File::new(ring, fd))
    }
}
