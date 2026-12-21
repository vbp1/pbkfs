//! Read-only probes may cross PATH_MAX when the diff and backup prefixes
//! differ or a sidecar extends the name. Resolve long prefixes via directory
//! descriptors instead of interpreting ENAMETOOLONG as absence.
use std::{
    fs, io,
    os::unix::{fs::OpenOptionsExt, io::AsRawFd},
    path::{Path, PathBuf},
};

pub(in crate::fs) fn probe<T>(
    path: &Path,
    op: impl FnOnce(&Path) -> io::Result<T>,
) -> io::Result<T> {
    if path.as_os_str().len() < libc::PATH_MAX as usize {
        return op(path);
    }
    let mut prefix = PathBuf::new();
    let mut dir = None;
    for part in path.components() {
        if prefix.as_os_str().len() > libc::PATH_MAX as usize / 2 {
            let fd = fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_PATH | libc::O_DIRECTORY)
                .open(&prefix)?;
            prefix = PathBuf::from(format!("/proc/self/fd/{}", fd.as_raw_fd()));
            dir = Some(fd);
        }
        prefix.push(part);
    }
    let result = op(&prefix);
    drop(dir);
    result
}
