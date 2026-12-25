use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

#[derive(Debug, Clone, Copy, Default)]
pub struct DiskSpace {
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub used_bytes: u64,
}

/// Queries real OS filesystem capacity for the mount containing `path` using `statvfs`.
pub fn query_disk_space(path: &Path) -> DiskSpace {
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return DiskSpace::default();
    };
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return DiskSpace::default();
    }
    let frsize = stat.f_frsize as u64;
    let total = (stat.f_blocks as u64).saturating_mul(frsize);
    let free = (stat.f_bavail as u64).saturating_mul(frsize);
    let used = total.saturating_sub(free);
    DiskSpace {
        total_bytes: total,
        free_bytes: free,
        used_bytes: used,
    }
}
