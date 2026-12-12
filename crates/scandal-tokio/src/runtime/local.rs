//! Local file bindings shared by metadata inspection and scan I/O.

use std::fs::File;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

use scandal::io::{CoalesceConfig, ObjectIdentity, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;

use super::{ObjectLease, ScanRuntime};

/// An open file and its identity at discovery time. Replacing the path leaves this
/// handle bound to the original file. Callers must avoid in-place modifications.
#[derive(Debug, Clone)]
pub struct LocalFileSnapshot {
    file: Arc<File>,
    identity: ObjectIdentity,
    byte_len: u64,
}

impl LocalFileSnapshot {
    /// Opens the path once and obtains all metadata from that handle.
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        let metadata = file.metadata()?;
        let byte_len = metadata.len();
        let location = format!("file://{}", path.display());
        #[cfg(unix)]
        let identity = ObjectIdentity::versioned(
            location,
            format!(
                "dev:{}:ino:{}:mtime:{}:{}:len:{byte_len}",
                metadata.dev(),
                metadata.ino(),
                metadata.mtime(),
                metadata.mtime_nsec()
            ),
        );
        // Without a stable file identifier, two opens with identical timestamps
        // and sizes could still refer to different files.
        #[cfg(not(unix))]
        let identity = ObjectIdentity::unique(&location);
        Ok(Self {
            file: Arc::new(file),
            identity,
            byte_len,
        })
    }

    /// Storage identity used for scheduler registration and cache keys.
    #[must_use]
    pub const fn identity(&self) -> &ObjectIdentity {
        &self.identity
    }

    /// Shared handle for positional reads against this snapshot.
    #[must_use]
    pub const fn file(&self) -> &Arc<File> {
        &self.file
    }

    /// File length at discovery time.
    #[must_use]
    pub const fn byte_len(&self) -> u64 {
        self.byte_len
    }
}

impl ScanRuntime {
    /// Routes reads to the discovered file without resolving its path again.
    #[must_use]
    pub fn register_open_file_leased(
        &self,
        file: &LocalFileSnapshot,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> ObjectLease {
        let len = file.byte_len();
        let spec = ObjectSpec::new(file.identity().clone(), concurrency, coalesce, Some(len));
        let lease = self.register_leased(spec, Some(len), ObjectLatencyProfile::nvme());
        self.io_router
            .register_open_file(lease.id(), Arc::clone(file.file()), len);
        lease
    }
}

#[cfg(unix)]
#[cfg(test)]
mod tests {
    use std::env;
    use std::fs::{self, File};
    use std::io::{self, Write};
    use std::process;
    use std::time::UNIX_EPOCH;

    use super::{LocalFileSnapshot, ScanRuntime};

    #[test]
    fn replacement_with_same_length_and_mtime_gets_a_distinct_route() -> io::Result<()> {
        let path = env::temp_dir().join(format!("scandal_snapshot_{}", process::id()));
        let open = |data: &[u8]| -> io::Result<LocalFileSnapshot> {
            let mut file = File::create_new(&path)?;
            file.write_all(data)?;
            file.set_modified(UNIX_EPOCH)?;
            let snapshot = LocalFileSnapshot::open(&path)?;
            fs::remove_file(&path)?;
            Ok(snapshot)
        };
        let old = open(b"old")?;
        let new = open(b"new")?;
        let runtime = ScanRuntime::new(1024 * 1024);
        let first = runtime.register_open_file_leased(&old, 1, None);
        let second = runtime.register_open_file_leased(&new, 1, None);
        assert_ne!(first.id(), second.id());
        assert_eq!(runtime.io_router().local_driver().registered_count(), 2);
        Ok(())
    }
}
