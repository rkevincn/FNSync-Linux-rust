//! Preserve typed Linux filesystem errors before string-based engine boundaries.
pub(crate) fn describe(error: std::io::Error) -> String {
    match error.raw_os_error() {
        Some(libc::ETXTBSY | libc::EBUSY) => format!("local-file-busy: 本地文件被占用，等待释放后重试：{error}"),
        _ => error.to_string(),
    }
}
pub(crate) fn waiting(error: &str) -> bool { error.contains("local-file-busy:") }
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_file_busy_is_distinct_from_internal_transaction_busy_and_permissions() {
        for errno in [libc::ETXTBSY, libc::EBUSY] {
            assert!(waiting(&describe(std::io::Error::from_raw_os_error(errno))));
        }
        assert!(!waiting("EBUSY: waiting for rename transaction"));
        assert!(!waiting(&describe(std::io::Error::from_raw_os_error(libc::EACCES))));
        assert!(!waiting(&describe(std::io::Error::from_raw_os_error(libc::EPERM))));
    }
}
