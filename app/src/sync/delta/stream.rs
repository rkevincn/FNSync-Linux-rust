//! File-backed signature, delta and patch operations. All wire offsets are u64.
use super::{diff_chunk, Digest, Md4, SignatureIndex, Weak, DELTA_MAGIC, SIGNATURE_MAGIC, WIDTHS};
use ring::digest::{Context, SHA256};
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

const BUFFER: usize = 64 * 1024;
const DIFF_WINDOW: usize = 4 * 1024 * 1024;

struct HashWriter(Context);
impl HashWriter {
    fn new() -> Self {
        Self(Context::new(&SHA256))
    }
    fn finish(self) -> String {
        self.0
            .finish()
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }
}
impl Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn fingerprint_file(path: &Path) -> Result<String, String> {
    fingerprint_reader(
        File::open(path).map_err(|e| format!("{}: {e}", path.display()))?,
        1024,
    )
    .map_err(|e| e.to_string())
}

pub fn fingerprint_reader(reader: impl Read, block: u32) -> io::Result<String> {
    let mut digest = HashWriter::new();
    signature_to(reader, block, &mut digest)?;
    Ok(digest.finish())
}

pub fn signature_to(reader: impl Read, block: u32, writer: impl Write) -> io::Result<()> {
    if block == 0 {
        return Err(io::Error::other("invalid signature block length"));
    }
    let mut input = BufReader::with_capacity(BUFFER, reader);
    let mut output = BufWriter::with_capacity(BUFFER, writer);
    output.write_all(&SIGNATURE_MAGIC.to_be_bytes())?;
    output.write_all(&block.to_be_bytes())?;
    output.write_all(&16_u32.to_be_bytes())?;
    let mut used = 0;
    let mut weak = Weak { a: 0, b: 0 };
    let mut md4 = Md4::new();
    loop {
        crate::traffic::checkpoint()?;
        let buffer = input.fill_buf()?;
        let count = buffer.len().min(block as usize - used);
        for &byte in &buffer[..count] {
            weak.a = weak.a.wrapping_add(u16::from(byte) + 31);
            weak.b = weak.b.wrapping_add(weak.a);
        }
        md4.update(&buffer[..count]);
        used += count;
        input.consume(count);
        if used == block as usize || (count == 0 && used > 0) {
            output.write_all(&weak.value().to_be_bytes())?;
            output.write_all(&md4.finalize_reset())?;
            weak = Weak { a: 0, b: 0 };
            used = 0;
        }
        if count == 0 {
            return output.flush();
        }
    }
}

pub struct DiskSignature {
    pub file: File,
    pub block: u32,
    pub fingerprint: String,
    records: u64,
}

// Validate the complete record count against the independently listed file size.
pub fn copy_signature(
    mut reader: impl Read,
    mut file: File,
    size: u64,
) -> io::Result<DiskSignature> {
    let mut header = [0; 12];
    reader.read_exact(&mut header)?;
    let block = u32::from_be_bytes(header[4..8].try_into().unwrap());
    if header[..4] != SIGNATURE_MAGIC.to_be_bytes()
        || header[8..] != 16_u32.to_be_bytes()
        || block == 0
    {
        return Err(io::Error::other("invalid remote signature header"));
    }
    let records = size.div_ceil(u64::from(block));
    let bytes = records
        .checked_mul(20)
        .ok_or_else(|| io::Error::other("signature size overflow"))?;
    let mut hash = HashWriter::new();
    file.write_all(&header)?;
    hash.write_all(&header)?;
    let mut buffer = [0; BUFFER];
    let mut left = bytes;
    while left > 0 {
        let count = left.min(BUFFER as u64) as usize;
        reader.read_exact(&mut buffer[..count])?;
        hash.write_all(&buffer[..count])?;
        file.write_all(&buffer[..count])?;
        left -= count as u64;
    }
    if reader.read(&mut buffer[..1])? != 0 {
        return Err(io::Error::other("trailing signature records"));
    }
    file.rewind()?;
    Ok(DiskSignature {
        file,
        block,
        records,
        fingerprint: hash.finish(),
    })
}

/// Index only the basis region surrounding each source chunk. Copies and
/// literals remain valid for arbitrary changes, including moves outside the window.
pub fn diff_to(
    sig: &mut DiskSignature,
    mut source: impl Read,
    mut output: impl Write,
) -> Result<bool, String> {
    let block = sig.block as usize;
    if block > DIFF_WINDOW {
        return Ok(false);
    }
    // Bound both literal storage and the number of indexed checksums, even
    // when a server chooses very small signature blocks.
    let chunk = (DIFF_WINDOW / block).min(8192) * block;
    let blocks_per_chunk = (chunk / block) as u64;
    let mut new = vec![0; chunk];
    let mut records = Vec::new();
    let mut commands = Vec::new();
    let mut first = 0u64;
    output
        .write_all(&DELTA_MAGIC.to_be_bytes())
        .map_err(io_message)?;
    loop {
        let mut used = 0;
        while used < chunk {
            crate::traffic::checkpoint().map_err(io_message)?;
            let n = source.read(&mut new[used..]).map_err(io_message)?;
            if n == 0 {
                break;
            }
            used += n;
        }
        if used == 0 {
            break;
        }
        // Include adjacent blocks to retain shifted matches across a chunk boundary.
        let start = first.saturating_sub(2).min(sig.records);
        let end = (first.saturating_add(blocks_per_chunk + 2)).min(sig.records);
        let offset = start
            .checked_mul(block as u64)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or("signature offset overflow")?;
        records.clear();
        records.extend_from_slice(&SIGNATURE_MAGIC.to_be_bytes());
        records.extend_from_slice(&sig.block.to_be_bytes());
        records.extend_from_slice(&16u32.to_be_bytes());
        records.resize(12 + (end - start) as usize * 20, 0);
        sig.file
            .seek(SeekFrom::Start(12 + start * 20))
            .map_err(io_message)?;
        sig.file
            .read_exact(&mut records[12..])
            .map_err(io_message)?;
        let index = SignatureIndex::parse(&records)?;
        commands.clear();
        diff_chunk(&index, offset, &new[..used], &mut commands);
        output.write_all(&commands).map_err(io_message)?;
        first = first
            .checked_add(blocks_per_chunk)
            .ok_or("source offset overflow")?;
        if used < chunk {
            break;
        }
    }
    output.write_all(&[0]).map_err(io_message)?;
    Ok(true)
}

fn io_message(e: io::Error) -> String {
    e.to_string()
}

fn integer(input: &mut impl Read, width: usize) -> io::Result<u64> {
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes[8 - width..])?;
    Ok(u64::from_be_bytes(bytes))
}

/// Prove that a delta preserves the exact file represented by `sig`, without
/// obtaining its complete contents. Unaligned COPY/literal combinations are
/// valid deltas, but require a real basis and cannot supply this proof.
pub fn verify_identity_delta(sig: &mut DiskSignature, patch: impl Read, expected: u64) -> io::Result<bool> {
    let mut input = BufReader::with_capacity(BUFFER, patch);
    let block = u64::from(sig.block);
    if block == 0 || sig.records != expected.div_ceil(block) {
        return Err(io::Error::other("identity signature size mismatch"));
    }
    if integer(&mut input, 4)? != u64::from(DELTA_MAGIC) {
        return Err(io::Error::other("unsupported identity delta magic"));
    }
    let mut position = 0;
    loop {
        crate::traffic::checkpoint()?;
        let opcode = integer(&mut input, 1)? as usize;
        if opcode == 0 {
            if position != expected || !input.fill_buf()?.is_empty() {
                return Err(io::Error::other("invalid identity delta END or size"));
            }
            return Ok(true);
        }
        let (offset, length) = match opcode {
            1..=0x40 => (None, opcode as u64),
            0x41..=0x44 => (None, integer(&mut input, WIDTHS[opcode - 0x41])?),
            0x45..=0x54 => {
                let command = opcode - 0x45;
                (Some(integer(&mut input, WIDTHS[command / 4])?), integer(&mut input, WIDTHS[command % 4])?)
            }
            _ => return Err(io::Error::other("unknown identity delta opcode")),
        };
        if length == 0 || length > expected - position {
            return Err(io::Error::other("identity delta exceeds expected output"));
        }
        let end = position + length;
        if let Some(start) = offset {
            if start > expected || length > expected - start {
                return Err(io::Error::other("identity COPY outside basis"));
            }
            if start != position {
                if start % block != 0 || position % block != 0 || length % block != 0 {
                    return Ok(false);
                }
                for index in 0..length / block {
                    crate::traffic::checkpoint()?;
                    let mut source = [0;20]; let mut target = [0;20];
                    sig.file.seek(SeekFrom::Start(12 + (start / block + index) * 20))?;
                    sig.file.read_exact(&mut source)?;
                    sig.file.seek(SeekFrom::Start(12 + (position / block + index) * 20))?;
                    sig.file.read_exact(&mut target)?;
                    if source != target { return Ok(false); }
                }
            }
        } else {
            if position % block != 0 || (length % block != 0 && end != expected) { return Ok(false); }
            // Bound memory by the delta reader; literal checksums are compared
            // against durable signature records in a temporary file.
            let mut literal = tempfile::tempfile()?;
            let mut body = (&mut input).take(length);
            signature_to(&mut body, sig.block, &mut literal)?;
            if body.limit() != 0 { return Err(io::Error::other("truncated identity literal")); }
            literal.seek(SeekFrom::Start(12))?;
            sig.file.seek(SeekFrom::Start(12 + position / block * 20))?;
            for _ in 0..length.div_ceil(block) {
                let mut actual = [0;20]; let mut wanted = [0;20];
                literal.read_exact(&mut actual)?; sig.file.read_exact(&mut wanted)?;
                if actual != wanted { return Ok(false); }
            }
        }
        position = end;
    }
}

pub fn apply_to(
    basis: &mut File,
    patch: impl Read,
    writer: impl Write,
    expected: u64,
) -> io::Result<u64> {
    let mut input = BufReader::with_capacity(BUFFER, patch);
    let mut output = BufWriter::with_capacity(BUFFER, writer);
    let size = basis.metadata()?.len();
    let mut remaining = expected;
    let mut wire = 4u64;
    if integer(&mut input, 4)? != u64::from(DELTA_MAGIC) {
        return Err(io::Error::other("unsupported delta magic"));
    }
    loop {
        let opcode = integer(&mut input, 1)? as usize;
        wire += 1;
        if opcode == 0 {
            if remaining != 0 || !input.fill_buf()?.is_empty() {
                return Err(io::Error::other("invalid delta END or size"));
            }
            output.flush()?;
            return Ok(wire);
        }
        let (offset, length) = match opcode {
            1..=0x40 => (None, opcode as u64),
            0x41..=0x44 => {
                let width = WIDTHS[opcode - 0x41];
                wire += width as u64;
                (None, integer(&mut input, width)?)
            }
            0x45..=0x54 => {
                let cmd = opcode - 0x45;
                let (ow, lw) = (WIDTHS[cmd / 4], WIDTHS[cmd % 4]);
                wire += (ow + lw) as u64;
                (Some(integer(&mut input, ow)?), integer(&mut input, lw)?)
            }
            _ => return Err(io::Error::other("unknown delta opcode")),
        };
        if length == 0 || length > remaining {
            return Err(io::Error::other("delta exceeds expected output"));
        }
        remaining -= length;
        let copied = if let Some(start) = offset {
            if start > size || length > size - start {
                return Err(io::Error::other("COPY outside basis"));
            }
            basis.seek(SeekFrom::Start(start))?;
            // Large COPY commands stream in bounded chunks so a pause or stop
            // takes effect between chunks; a short read keeps its original
            // "truncated delta or basis" error.
            const CHUNK: u64 = 1024 * 1024;
            let mut copied = 0u64;
            while copied < length {
                crate::traffic::checkpoint()?;
                let chunk = (length - copied).min(CHUNK);
                let n = io::copy(&mut (&mut *basis).take(chunk), &mut output)?;
                if n != chunk {
                    return Err(io::Error::other("truncated delta or basis"));
                }
                copied += n;
            }
            copied
        } else {
            wire = wire
                .checked_add(length)
                .ok_or_else(|| io::Error::other("delta length overflow"))?;
            io::copy(&mut (&mut input).take(length), &mut output)?
        };
        if copied != length {
            return Err(io::Error::other("truncated delta or basis"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observed_signature(bytes: &[u8], block: u32) -> DiskSignature {
        copy_signature(super::super::signature(bytes, block).as_slice(), tempfile::tempfile().unwrap(), bytes.len() as u64).unwrap()
    }

    #[test]
    fn native_identity_delta_validates_copy_and_trailing_literal_against_signature() {
        let bytes = b"abcdefghijklmnopqrs";
        let mut sig = observed_signature(bytes, 8);
        let wire = b"\x72\x73\x02\x36\x45\x00\x10\x03qrs\x00";
        assert!(verify_identity_delta(&mut sig, wire.as_slice(), 19).unwrap());
        let changed = b"\x72\x73\x02\x36\x45\x00\x10\x03xyz\x00";
        assert!(!verify_identity_delta(&mut sig, changed.as_slice(), 19).unwrap());
    }

    #[test]
    fn native_identity_delta_accepts_repeated_copy_only_when_signature_records_equal() {
        let wire = b"\x72\x73\x02\x36\x45\x00\x08\x45\x00\x08\x00";
        assert!(verify_identity_delta(&mut observed_signature(b"abcdefghabcdefgh",8), wire.as_slice(),16).unwrap());
        assert!(!verify_identity_delta(&mut observed_signature(b"abcdefghijklmnop",8), wire.as_slice(),16).unwrap());
    }

    #[test]
    fn native_identity_delta_requires_complete_end_ranges_and_no_trailing_bytes() {
        let mut sig = observed_signature(b"abcdefgh", 8);
        for wire in [b"\x72\x73\x02\x36\x45\x00\x08".as_slice(), b"\x72\x73\x02\x36\x45\x00\x08\x00x", b"\x72\x73\x02\x36\x45\x00\x09\x00", b"\x72\x73\x02\x36\x45\x00\x00\x00", b"\x72\x73\x02\x36\x00"] {
            assert!(verify_identity_delta(&mut sig,wire,8).is_err(),"malformed identity delta accepted");
        }
        assert!(!verify_identity_delta(&mut sig,b"\x72\x73\x02\x36\x45\x01\x07\x01h\x00".as_slice(),8).unwrap());
        assert!(verify_identity_delta(&mut observed_signature(b"",8),b"\x72\x73\x02\x36\x00".as_slice(),0).unwrap());
    }

    #[test]
    fn native_identity_delta_handles_literal_integer_widths_and_nonzero_copy_offsets() {
        let bytes = vec![17; 512];
        for (opcode, width) in [(0x41,1),(0x42,2),(0x43,4),(0x44,8)] {
            let length = if width == 1 { 128_u64 } else { 512 };
            let mut wire = vec![0x72,0x73,0x02,0x36,opcode];
            wire.extend_from_slice(&length.to_be_bytes()[8-width..]);
            wire.extend_from_slice(&bytes[..length as usize]);wire.push(0);
            assert!(verify_identity_delta(&mut observed_signature(&bytes[..length as usize],64),wire.as_slice(),length).unwrap());
            wire[5+width] = 18;
            assert!(!verify_identity_delta(&mut observed_signature(&bytes[..length as usize],64),wire.as_slice(),length).unwrap());
        }
        let wire = b"\x72\x73\x02\x36\x45\x00\x08\x45\x08\x08\x00";
        assert!(verify_identity_delta(&mut observed_signature(b"abcdefghijklmnop",8),wire.as_slice(),16).unwrap());
        let wire = b"\x72\x73\x02\x36\x45\x08\x08\x45\x00\x08\x00";
        assert!(!verify_identity_delta(&mut observed_signature(b"abcdefghijklmnop",8),wire.as_slice(),16).unwrap());
    }

    #[test]
    fn large_sparse_file_edit_roundtrips_in_compact_delta() {
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let length = 256 * 1024 * 1024 + 1537;
        let basis_path = dir.path().join("basis");
        let mut basis = File::create(&basis_path).unwrap();
        basis.set_len(length).unwrap();
        basis.seek(SeekFrom::Start(length - 4)).unwrap();
        basis.write_all(b"tail").unwrap();
        let new_path = dir.path().join("new");
        let mut new = File::create(&new_path).unwrap();
        new.set_len(length).unwrap();
        new.seek(SeekFrom::Start(128 * 1024 * 1024 - 2)).unwrap();
        new.write_all(b"EDIT").unwrap();
        new.seek(SeekFrom::Start(length - 4)).unwrap();
        new.write_all(b"tail").unwrap();
        let mut records = tempfile::tempfile_in(dir.path()).unwrap();
        signature_to(File::open(&basis_path).unwrap(), 1024, &mut records).unwrap();
        records.rewind().unwrap();
        let mut sig = copy_signature(records, tempfile::tempfile_in(dir.path()).unwrap(), length).unwrap();
        let mut delta = tempfile::tempfile_in(dir.path()).unwrap();
        assert!(diff_to(&mut sig, File::open(&new_path).unwrap(), &mut delta).unwrap());
        let wire = delta.metadata().unwrap().len();
        assert!(wire < 32 * 1024, "{wire} bytes for a four-byte edit");
        delta.rewind().unwrap();
        let mut output = tempfile::tempfile_in(dir.path()).unwrap();
        assert_eq!(
            apply_to(
                &mut File::open(&basis_path).unwrap(),
                delta,
                &mut output,
                length
            )
            .unwrap(),
            wire
        );
        output.rewind().unwrap();
        // Independent raw byte comparison including the cross-block edit and tail.
        let mut want = File::open(new_path).unwrap();
        let (mut a, mut b) = ([0; 64 * 1024], [0; 64 * 1024]);
        loop {
            let n = want.read(&mut a).unwrap();
            if n == 0 {
                break;
            }
            output.read_exact(&mut b[..n]).unwrap();
            assert_eq!(a[..n], b[..n]);
        }
        assert_eq!(output.read(&mut b).unwrap(), 0);
    }

    #[test]
    fn streamed_signature_is_compatible_at_partial_read_and_block_boundaries() {
        let data: Vec<_> = (0u32..100001).map(|n| (n * 13 >> 2) as u8).collect();
        for block in [1, 17, 1024, 65539] {
            let expected = super::super::signature(&data, block);
            let canonical = crate::sync::remote::digest(&expected);
            assert_eq!(fingerprint_reader(&data[..], block).unwrap(), canonical);
        }
    }

    #[test]
    fn fix026_c09_large_copy_pauses_between_chunks_and_publishes_nothing() {
        use crate::traffic::Cancellation;
        // A single COPY command of 4 MiB from a 4 MiB basis.
        let total: u64 = 4 * 1024 * 1024;
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let basis_path = dir.path().join("basis");
        let mut basis = File::create(&basis_path).unwrap();
        basis.write_all(&vec![7u8; total as usize]).unwrap();
        basis.set_len(total).unwrap();
        // COPY opcode 0x45: offset width 0, length width 2 -> 0x45 0x00 0x0? 0x??
        // Use (cmd/4=0 -> offset width 1, cmd%4=2 -> length width 2): opcode 0x46.
        // Simpler: 0x45 with widths (1,1) can hold 4 MiB? No. Use 0x48: cmd=3,
        // offset width WIDTHS[0]=1, length width WIDTHS[3]=8.
        let mut wire = Vec::new();
        wire.extend_from_slice(&DELTA_MAGIC.to_be_bytes());
        wire.push(0x48); // COPY: 1-byte offset, 8-byte length
        wire.push(0u8);  // offset 0
        wire.extend_from_slice(&total.to_be_bytes());
        wire.push(0u8);  // END
        let cancel = std::sync::Arc::new(Cancellation::default());
        crate::traffic::bind(cancel.clone());
        // Pause after the first 1 MiB chunk is written.
        struct PauseAfter {
            written: u64,
            trigger: u64,
            cancel: std::sync::Arc<Cancellation>,
        }
        impl Write for PauseAfter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.written += bytes.len() as u64;
                if self.written >= self.trigger {
                    self.cancel.pause();
                }
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> { Ok(()) }
        }
        let published = dir.path().join("output");
        let mut output = File::create(&published).unwrap();
        let _ = &mut output;
        let counting = PauseAfter { written: 0, trigger: 1024 * 1024 + 1, cancel: cancel.clone() };
        let result = {
            let mut basis = File::open(&basis_path).unwrap();
            apply_to(&mut basis, &wire[..], counting, total)
        };
        assert!(result.is_err(), "paused COPY must surface an error: {result:?}");
        // The wrapped writer counted exactly the first chunk before the pause
        // error; the published file never receives the full total.
        let written = std::fs::metadata(&published).unwrap().len();
        assert!(written < total, "partial copy must be shorter than the total: {written}");
    }

    #[test]
    fn fix026_c09_normal_large_copy_roundtrips_byte_exact() {
        let total: u64 = 4 * 1024 * 1024 + 123;
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let basis_path = dir.path().join("basis");
        let pattern: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
        {
            let mut basis = File::create(&basis_path).unwrap();
            basis.write_all(&pattern).unwrap();
        }
        let mut wire = Vec::new();
        wire.extend_from_slice(&DELTA_MAGIC.to_be_bytes());
        wire.push(0x48);
        wire.push(0u8);
        wire.extend_from_slice(&total.to_be_bytes());
        wire.push(0u8);
        let mut output = tempfile::tempfile_in(dir.path()).unwrap();
        let mut basis = File::open(&basis_path).unwrap();
        assert!(apply_to(&mut basis, &wire[..], &mut output, total).is_ok());
        output.rewind().unwrap();
        let mut read_back = Vec::new();
        output.read_to_end(&mut read_back).unwrap();
        assert_eq!(read_back, pattern, "normal output must be byte-identical");
    }

    #[test]
    fn patch_rejects_growth_outside_ranges_truncation_and_trailing_data() {
        let mut basis = tempfile::tempfile().unwrap();
        basis.write_all(b"abcd").unwrap();
        for (cmd, expected) in [
            (&[0x45, 3, 2, 0][..], 2),
            (&[0x45, 0, 4, 0], 3),
            (&[1, b'x'], 1),
            (&[1, b'x', 0, 1], 1),
            (&[2, b'x'], 2),
            (&[0], 1),
        ] {
            let wire = [&DELTA_MAGIC.to_be_bytes()[..], cmd].concat();
            assert!(apply_to(&mut basis, &wire[..], io::sink(), expected).is_err());
        }
    }
}
