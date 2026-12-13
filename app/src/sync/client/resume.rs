//! Upload offsets are evidence about the actual source/delta body, not plain file offsets.
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
#[derive(Clone, Debug, Default)]
pub(super) struct UploadResume { pub offset: u64, pub checksum: Option<String>, pub guard: Option<String> }
impl UploadResume {
    pub fn from_headers(offset: Option<&str>, checksum: Option<&str>, guard: Option<&str>) -> Self {
        let guard = guard.filter(|s| !s.is_empty() && s.len() <= 4096 && !s.bytes().any(|b| b.is_ascii_control())).map(str::to_owned);
        let offset = match offset {
            None => 0,
            Some(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => s.parse().unwrap_or(u64::MAX),
            Some(_) => u64::MAX,
        };
        Self { offset, checksum: checksum.map(str::to_owned), guard }
    }
    pub fn verified_offset(&self, body: &mut File) -> Result<u64, String> {
        if self.offset == 0 || self.offset > body.metadata().map_err(|e| e.to_string())?.len() { return Ok(0); }
        let Some(checksum) = self.checksum.as_deref().filter(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())) else { return Ok(0); };
        let start = self.offset.saturating_sub(4096);
        body.seek(SeekFrom::Start(start)).map_err(|e| e.to_string())?;
        struct Checked<R>(R);
        impl<R: Read> Read for Checked<R> {
            fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
                crate::traffic::checkpoint()?;
                self.0.read(bytes)
            }
        }
        let input = Checked((&*body).take(self.offset - start));
        let hash = crate::proto::authx::md5_reader(input).map_err(crate::sync::local_error::describe)?;
        body.rewind().map_err(|e| e.to_string())?;
        let actual: String = hash.iter().map(|b| format!("{b:02x}")).collect();
        Ok(if actual.eq_ignore_ascii_case(checksum) { self.offset } else { 0 })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn native_resume_hashes_only_the_last_4096_entity_bytes() {
        let mut body = tempfile::tempfile().unwrap();
        body.write_all(&[b'a'; 4096]).unwrap();
        body.write_all(&[b'b'; 4096]).unwrap();
        body.write_all(b"suffix").unwrap();
        let offered = UploadResume::from_headers(Some("8192"), Some("bdb166b6061ee9331efe719dcee62b41"), Some("guard"));
        assert_eq!(offered.verified_offset(&mut body).unwrap(), 8192);
    }
    #[test]
    fn native_raw_resume_does_not_require_an_existing_file_guard() {
        let mut body = tempfile::tempfile().unwrap();
        body.write_all(b"abcnew").unwrap();
        let offered = UploadResume::from_headers(Some("3"), Some("900150983cd24fb0d6963f7d28e17f72"), None);
        assert_eq!(offered.verified_offset(&mut body).unwrap(), 3);
    }
    #[test]
    fn upload_resume_validates_prefix_and_restarts_on_mismatch() {
        let mut body = tempfile::tempfile().unwrap();
        body.write_all(b"abcnew").unwrap();
        let known = UploadResume { offset: 3, checksum: Some("900150983cd24fb0d6963f7d28e17f72".into()), guard: Some("opaque".into()) };
        assert_eq!(known.verified_offset(&mut body).unwrap(), 3);
        assert_eq!(UploadResume { offset: 99, ..known.clone() }.verified_offset(&mut body).unwrap(), 0);
        assert_eq!(UploadResume { checksum: Some("bad".into()), ..known.clone() }.verified_offset(&mut body).unwrap(), 0);
        assert_eq!(UploadResume { checksum: None, ..known.clone() }.verified_offset(&mut body).unwrap(), 0);
        body.set_len(2).unwrap();
        assert_eq!(known.verified_offset(&mut body).unwrap(), 0);
    }
}
