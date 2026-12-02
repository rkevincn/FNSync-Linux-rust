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
            io::copy(&mut (&mut *basis).take(length), &mut output)?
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
