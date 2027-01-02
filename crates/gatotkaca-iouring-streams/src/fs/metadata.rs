//! What the kernel knows about a file.

use std::{
    fmt,
    fs::Permissions,
    io,
    os::unix::fs::PermissionsExt,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use gatotkaca_iouring_contracts::errors::RingError;

/// What [`File::metadata`](super::File::metadata) tells: the methods of [`std::fs::Metadata`] and of its
/// [`MetadataExt`](std::os::unix::fs::MetadataExt), without that trait.
#[derive(Clone)]
pub struct Metadata(libc::statx);

impl Metadata {
    pub(super) fn new(answer: libc::statx) -> Self {
        Self(answer)
    }

    /// What kind of file it is.
    pub fn file_type(&self) -> FileType {
        FileType(self.mode() & libc::S_IFMT)
    }

    /// Whether it is a directory.
    pub fn is_dir(&self) -> bool {
        self.file_type().is_dir()
    }

    /// Whether it is a regular file.
    pub fn is_file(&self) -> bool {
        self.file_type().is_file()
    }

    /// Whether it is a symbolic link. Only one opened with `O_PATH | O_NOFOLLOW` can be.
    pub fn is_symlink(&self) -> bool {
        self.file_type().is_symlink()
    }

    /// How many bytes the file has.
    #[expect(clippy::len_without_is_empty, reason = "the standard library has none")]
    pub fn len(&self) -> u64 {
        self.0.stx_size
    }

    /// Who may do what, as [`File::set_permissions`](super::File::set_permissions) takes it.
    pub fn permissions(&self) -> Permissions {
        Permissions::from_mode(self.mode())
    }

    /// When its content was last changed.
    pub fn modified(&self) -> io::Result<SystemTime> {
        time(self.0.stx_mtime)
    }

    /// When it was last read, as far as the file system notes that.
    pub fn accessed(&self) -> io::Result<SystemTime> {
        time(self.0.stx_atime)
    }

    /// When it was created. If the file system does not know, that is an error of the kind `Unsupported`.
    pub fn created(&self) -> io::Result<SystemTime> {
        if self.0.stx_mask & libc::STATX_BTIME == 0 {
            return Err(RingError::Unsupported.into());
        }
        time(self.0.stx_btime)
    }

    /// The device that holds the file.
    pub fn dev(&self) -> u64 {
        libc::makedev(self.0.stx_dev_major, self.0.stx_dev_minor)
    }

    /// The number of its inode.
    pub fn ino(&self) -> u64 {
        self.0.stx_ino
    }

    /// Its kind and permissions, as `st_mode` has them.
    pub fn mode(&self) -> u32 {
        self.0.stx_mode.into()
    }

    /// How many names it has.
    pub fn nlink(&self) -> u64 {
        self.0.stx_nlink.into()
    }

    /// The user it belongs to.
    pub fn uid(&self) -> u32 {
        self.0.stx_uid
    }

    /// The group it belongs to.
    pub fn gid(&self) -> u32 {
        self.0.stx_gid
    }

    /// Which device it is, if it is one.
    pub fn rdev(&self) -> u64 {
        libc::makedev(self.0.stx_rdev_major, self.0.stx_rdev_minor)
    }

    /// The same as [`len`](Self::len).
    pub fn size(&self) -> u64 {
        self.len()
    }

    /// When it was last read, in seconds since 1970.
    pub fn atime(&self) -> i64 {
        self.0.stx_atime.tv_sec
    }

    /// The nanoseconds of [`atime`](Self::atime).
    pub fn atime_nsec(&self) -> i64 {
        self.0.stx_atime.tv_nsec.into()
    }

    /// When its content was last changed, in seconds since 1970.
    pub fn mtime(&self) -> i64 {
        self.0.stx_mtime.tv_sec
    }

    /// The nanoseconds of [`mtime`](Self::mtime).
    pub fn mtime_nsec(&self) -> i64 {
        self.0.stx_mtime.tv_nsec.into()
    }

    /// When its content or what is told here was last changed, in seconds since 1970.
    pub fn ctime(&self) -> i64 {
        self.0.stx_ctime.tv_sec
    }

    /// The nanoseconds of [`ctime`](Self::ctime).
    pub fn ctime_nsec(&self) -> i64 {
        self.0.stx_ctime.tv_nsec.into()
    }

    /// The size of a transfer that suits the file system.
    pub fn blksize(&self) -> u64 {
        self.0.stx_blksize.into()
    }

    /// How much room it takes, in units of 512 bytes.
    pub fn blocks(&self) -> u64 {
        self.0.stx_blocks
    }
}

/// A time as the kernel tells it: the nanoseconds count forward, also before 1970.
fn time(stamp: libc::statx_timestamp) -> io::Result<SystemTime> {
    let seconds = Duration::from_secs(stamp.tv_sec.unsigned_abs());
    let second = if stamp.tv_sec < 0 { UNIX_EPOCH.checked_sub(seconds) } else { UNIX_EPOCH.checked_add(seconds) };
    let time = second.and_then(|second| second.checked_add(Duration::from_nanos(stamp.tv_nsec.into())));
    time.ok_or_else(|| RingError::InvalidArgument.into())
}

impl fmt::Debug for Metadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Metadata")
            .field("file_type", &self.file_type())
            .field("permissions", &self.permissions())
            .field("len", &self.len())
            .field("modified", &self.modified())
            .field("accessed", &self.accessed())
            .field("created", &self.created())
            .finish_non_exhaustive()
    }
}

/// What kind of file it is: the methods of [`std::fs::FileType`] and of its [`FileTypeExt`](std::os::unix::fs::FileTypeExt), without that trait.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileType(u32);

macro_rules! kinds {
    ($($(#[$doc:meta])* $name:ident: $kind:ident),* $(,)?) => {
        impl FileType {
            $(
                $(#[$doc])*
                pub fn $name(&self) -> bool {
                    self.0 == libc::$kind
                }
            )*
        }

        impl fmt::Debug for FileType {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let mut f = f.debug_struct("FileType");
                $(if self.$name() {
                    f.field(stringify!($name), &true);
                })*
                f.finish()
            }
        }
    };
}

kinds! {
    /// A directory.
    is_dir: S_IFDIR,
    /// A regular file.
    is_file: S_IFREG,
    /// A symbolic link.
    is_symlink: S_IFLNK,
    /// A block device, such as a disk.
    is_block_device: S_IFBLK,
    /// A character device, such as a terminal.
    is_char_device: S_IFCHR,
    /// A pipe.
    is_fifo: S_IFIFO,
    /// A socket.
    is_socket: S_IFSOCK,
}
