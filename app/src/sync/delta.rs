//! Raw librsync-compatible CRC31/MD4 signatures and bounded delta processing.

use md4::{Digest, Md4};
use std::collections::{HashMap, HashSet};
mod stream;
pub use stream::{
    apply_to, copy_signature, diff_to, fingerprint_file, fingerprint_reader, signature_to,
    DiskSignature, verify_identity_delta,
};

const SIGNATURE_MAGIC: u32 = 0x7273_0136;
const DELTA_MAGIC: u32 = 0x7273_0236;
const MAX_OUTPUT: usize = 256 * 1024 * 1024;
const WIDTHS: [usize; 4] = [1, 2, 4, 8];

#[derive(Clone, Copy)]
struct Weak {
    a: u16,
    b: u16,
}

impl Weak {
    fn calculate(data: &[u8]) -> Self {
        let mut crc = Self { a: 0, b: 0 };
        for &byte in data {
            crc.a = crc.a.wrapping_add(u16::from(byte) + 31);
            crc.b = crc.b.wrapping_add(crc.a);
        }
        crc
    }

    fn value(self) -> u32 {
        u32::from(self.a) | (u32::from(self.b) << 16)
    }

    fn advance(&mut self, removed: u8, added: Option<u8>, window: usize) {
        let removed = u16::from(removed) + 31;
        self.a = self.a.wrapping_sub(removed);
        self.b = self.b.wrapping_sub((window as u16).wrapping_mul(removed));
        if let Some(added) = added {
            self.a = self.a.wrapping_add(u16::from(added) + 31);
            self.b = self.b.wrapping_add(self.a);
        }
    }
}

/// Calculate a raw MD4 signature. A zero block size produces an invalid empty
/// signature rather than panicking; callers should use the server block size.
pub fn signature(data: &[u8], block_len: u32) -> Vec<u8> {
    if block_len == 0 {
        return Vec::new();
    }
    let mut output = Vec::new();
    output.extend_from_slice(&SIGNATURE_MAGIC.to_be_bytes());
    output.extend_from_slice(&block_len.to_be_bytes());
    output.extend_from_slice(&16_u32.to_be_bytes());
    for block in data.chunks(block_len as usize) {
        output.extend_from_slice(&Weak::calculate(block).value().to_be_bytes());
        output.extend_from_slice(&Md4::digest(block));
    }
    output
}

struct SignatureIndex<'a> {
    block_len: usize,
    records: &'a [u8],
    weak: HashSet<u32>,
    blocks: HashMap<(u32, [u8; 16]), usize>,
}

impl<'a> SignatureIndex<'a> {
    fn parse(sig: &'a [u8]) -> Result<Self, String> {
        let header = sig.get(..12).ok_or("truncated signature header")?;
        if header[..4] != SIGNATURE_MAGIC.to_be_bytes() {
            return Err("unsupported signature magic".into());
        }
        let block_len = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
        if block_len == 0 || block_len > MAX_OUTPUT {
            return Err("invalid signature block length".into());
        }
        if header[8..12] != 16_u32.to_be_bytes() {
            return Err("unsupported signature strong checksum length".into());
        }
        let records = &sig[12..];
        if records.len() % 20 != 0 {
            return Err("truncated signature block".into());
        }
        let mut index = Self {
            block_len,
            records,
            weak: HashSet::new(),
            blocks: HashMap::new(),
        };
        for (number, record) in records.chunks_exact(20).enumerate() {
            let weak = u32::from_be_bytes(record[..4].try_into().unwrap());
            let strong: [u8; 16] = record[4..].try_into().unwrap();
            index.weak.insert(weak);
            index
                .blocks
                .entry((weak, strong))
                .or_insert(number * block_len);
        }
        Ok(index)
    }

    fn find(&self, weak: Weak, bytes: &[u8], preferred: Option<usize>) -> Option<usize> {
        let weak = weak.value();
        if !self.weak.contains(&weak) {
            return None;
        }
        let strong: [u8; 16] = Md4::digest(bytes).into();
        if let Some(offset) = preferred.filter(|p| p % self.block_len == 0) {
            let start = (offset / self.block_len).checked_mul(20)?;
            if let Some(record) = self.records.get(start..).and_then(|s| s.get(..20)) {
                if record[..4] == weak.to_be_bytes() && record[4..] == strong {
                    return Some(offset);
                }
            }
        }
        self.blocks.get(&(weak, strong)).copied()
    }
}

fn integer_width(value: usize) -> usize {
    if value <= u8::MAX as usize {
        0
    } else if value <= u16::MAX as usize {
        1
    } else if value <= u32::MAX as usize {
        2
    } else {
        3
    }
}

fn write_integer(output: &mut Vec<u8>, value: usize, width: usize) {
    let bytes = (value as u64).to_be_bytes();
    output.extend_from_slice(&bytes[8 - WIDTHS[width]..]);
}

fn write_literal(output: &mut Vec<u8>, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    if bytes.len() <= 64 {
        output.push(bytes.len() as u8);
    } else {
        let width = integer_width(bytes.len());
        output.push(0x41 + width as u8);
        write_integer(output, bytes.len(), width);
    }
    output.extend_from_slice(bytes);
}

fn write_copy(output: &mut Vec<u8>, offset: usize, length: usize) {
    let offset_width = integer_width(offset);
    let length_width = integer_width(length);
    output.push(0x45 + (offset_width * 4 + length_width) as u8);
    write_integer(output, offset, offset_width);
    write_integer(output, length, length_width);
}

/// Find full or final partial signature blocks using a rolling weak checksum.
/// Strong MD4 comparison prevents a weak collision from selecting a COPY.
pub fn diff(sig: &[u8], new: &[u8]) -> Result<Vec<u8>, String> {
    if new.len() > MAX_OUTPUT {
        return Err("new file exceeds size limit".into());
    }
    let index = SignatureIndex::parse(sig)?;
    let mut output = DELTA_MAGIC.to_be_bytes().to_vec();
    diff_chunk(&index, 0, new, &mut output);
    output.push(0);
    Ok(output)
}

fn diff_chunk(index: &SignatureIndex, base_offset: usize, new: &[u8], output: &mut Vec<u8>) {
    if index.blocks.is_empty() {
        write_literal(output, new);
        return;
    }
    let mut position = 0;
    let mut literal_start = 0;
    let mut pending_copy: Option<(usize, usize)> = None;
    let mut window = new.len().min(index.block_len);
    let mut weak = Weak::calculate(&new[..window]);
    while position < new.len() {
        let end = position + window;
        // Repeated blocks (including sparse holes) should extend the same COPY.
        let preferred =
            pending_copy.and_then(|(start, len)| (start + len).checked_sub(base_offset));
        if let Some(offset) = index.find(weak, &new[position..end], preferred) {
            let offset = offset + base_offset;
            if literal_start < position {
                if let Some((offset, length)) = pending_copy.take() {
                    write_copy(output, offset, length);
                }
                write_literal(output, &new[literal_start..position]);
            }
            match pending_copy {
                Some((previous, length)) if previous + length == offset => {
                    pending_copy = Some((previous, length + window));
                }
                Some((previous, length)) => {
                    write_copy(output, previous, length);
                    pending_copy = Some((offset, window));
                }
                None => pending_copy = Some((offset, window)),
            }
            position = end;
            literal_start = position;
            window = (new.len() - position).min(index.block_len);
            weak = Weak::calculate(&new[position..position + window]);
        } else {
            weak.advance(new[position], new.get(end).copied(), window);
            position += 1;
            window = (new.len() - position).min(index.block_len);
        }
    }
    if let Some((offset, length)) = pending_copy {
        write_copy(output, offset, length);
    }
    write_literal(output, &new[literal_start..]);
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], String> {
        let end = self
            .position
            .checked_add(length)
            .ok_or("delta length overflow")?;
        let bytes = self
            .bytes
            .get(self.position..end)
            .ok_or("truncated delta")?;
        self.position = end;
        Ok(bytes)
    }

    fn integer(&mut self, width: usize) -> Result<usize, String> {
        let mut value = 0_u64;
        for &byte in self.take(width)? {
            value = (value << 8) | u64::from(byte);
        }
        usize::try_from(value).map_err(|_| "delta integer overflow".into())
    }
}

fn reserve_output(output: &mut Vec<u8>, length: usize) -> Result<(), String> {
    if output
        .len()
        .checked_add(length)
        .is_none_or(|len| len > MAX_OUTPUT)
    {
        return Err("delta output exceeds 256 MiB limit".into());
    }
    output
        .try_reserve(length)
        .map_err(|_| "unable to allocate delta output".into())
}

/// Rebuild a complete file, rejecting malformed streams and outputs over 256 MiB.
pub fn apply(basis: &[u8], delta: &[u8]) -> Result<Vec<u8>, String> {
    let mut reader = Reader {
        bytes: delta,
        position: 0,
    };
    if reader.take(4)? != DELTA_MAGIC.to_be_bytes() {
        return Err("unsupported delta magic".into());
    }
    let mut output = Vec::new();
    loop {
        let opcode = reader.integer(1)? as u8;
        let length = match opcode {
            0 => {
                if reader.position != delta.len() {
                    return Err("trailing bytes after delta END".into());
                }
                return Ok(output);
            }
            1..=0x40 => usize::from(opcode),
            0x41..=0x44 => reader.integer(WIDTHS[usize::from(opcode - 0x41)])?,
            0x45..=0x54 => {
                let command = usize::from(opcode - 0x45);
                let offset = reader.integer(WIDTHS[command / 4])?;
                let length = reader.integer(WIDTHS[command % 4])?;
                // Validate both bounds before reserving memory for this COPY.
                let end = offset.checked_add(length).ok_or("COPY range overflow")?;
                let bytes = basis.get(offset..end).ok_or("COPY outside basis")?;
                reserve_output(&mut output, length)?;
                output.extend_from_slice(bytes);
                continue;
            }
            _ => return Err("unknown delta opcode".into()),
        };
        if output
            .len()
            .checked_add(length)
            .is_none_or(|len| len > MAX_OUTPUT)
        {
            return Err("delta output exceeds 256 MiB limit".into());
        }
        let bytes = reader.take(length)?;
        reserve_output(&mut output, length)?;
        output.extend_from_slice(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        s.as_bytes()
            .chunks_exact(2)
            .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
            .collect()
    }

    // Independently calculated with Python CRC31 and existing libcrypto MD4.
    fn independent_signature() -> Vec<u8> {
        hex(concat!(
            "727301360000040000000010",
            "c0008000ee9e857a30fe7d5a0dc88cf9fc68b2c7",
            "c200840018d026c6b2bf514c4b180851bc730b69",
            "3100620026fc481d81677e35e143919081316aa7"
        ))
    }

    fn independent_basis() -> Vec<u8> {
        let mut data = vec![b'A'; 1024];
        data.extend_from_slice(&vec![b'B'; 1024]);
        data.extend_from_slice(&vec![b'C'; 256]);
        data
    }

    #[test]
    fn signature_matches_independent_md4_and_partial_block_fixture() {
        assert_eq!(
            signature(b"AAAABBBBCCC", 4),
            hex(concat!(
                "727301360000000400000010",
                "03c0018090353ed2d3d2cd620347ff246e8fbab6",
                "03ca0184ce6cc8bf0fdcd7b967ae8d32c51799c9",
                "024c0126a2c8ebbea7404822ff005be0286a9bdb"
            ))
        );
        assert_eq!(
            signature(&independent_basis(), 1024),
            independent_signature()
        );
    }

    #[test]
    fn empty_signature_is_the_nas_no_basis_request() {
        assert_eq!(signature(b"", 1024), hex("727301360000040000000010"));
    }

    #[test]
    fn applies_nas_witness_copy_literal_copy_format() {
        let mut basis = vec![b'A'; 4096];
        basis.extend_from_slice(&vec![b'B'; 4096]);
        let mut delta = hex("72730236460010004140");
        delta.extend_from_slice(&vec![b'Z'; 64]);
        delta.extend_from_slice(&hex("4a10400fc000"));
        let mut expected = vec![b'A'; 4096];
        expected.extend_from_slice(&vec![b'Z'; 64]);
        expected.extend_from_slice(&vec![b'B'; 4032]);
        assert_eq!(delta.len(), 80);
        assert_eq!(apply(&basis, &delta).unwrap(), expected);
    }

    #[test]
    fn rolling_match_recovers_shifted_blocks_and_saves_transfer_bytes() {
        let basis = independent_basis();
        let mut new = b"PFX".to_vec();
        new.extend_from_slice(&basis);
        let delta = diff(&independent_signature(), &new).unwrap();
        assert!(delta.len() < 32, "shifted data should reuse COPY blocks");
        assert_eq!(apply(&basis, &delta).unwrap(), new);
    }

    #[test]
    fn deletion_and_middle_insert_reuse_surviving_blocks() {
        let basis = independent_basis();
        let mut new = basis[1024..2048].to_vec();
        new.extend_from_slice(b"insert");
        new.extend_from_slice(&basis[..1024]);
        new.extend_from_slice(&basis[2048..]);
        let delta = diff(&independent_signature(), &new).unwrap();
        assert!(delta.len() < 64);
        assert_eq!(apply(&basis, &delta).unwrap(), new);
    }

    #[test]
    fn empty_basis_emits_literals_for_new_contents() {
        let data = vec![b'X'; 918];
        let delta = diff(&hex("727301360000040000000010"), &data).unwrap();
        assert_eq!(&delta[..7], &hex("72730236420396"));
        assert_eq!(delta.len(), 926);
        assert_eq!(apply(b"", &delta).unwrap(), data);
    }

    #[test]
    fn supports_literal_and_copy_integer_widths() {
        for (literal, copy) in [
            ("4101", "450001"),
            ("420001", "4a00000001"),
            ("4300000001", "4f0000000000000001"),
            ("440000000000000001", "5400000000000000000000000000000001"),
        ] {
            let mut delta = hex("72730236");
            delta.extend(hex(literal));
            delta.push(b'L');
            delta.extend(hex(copy));
            delta.push(0);
            assert_eq!(apply(b"C", &delta).unwrap(), b"LC");
        }
        assert_eq!(apply(b"", &hex("727302360341424300")).unwrap(), b"ABC");
    }

    #[test]
    fn malformed_signature_is_rejected_before_diffing() {
        for invalid in [
            "",
            "72730136",
            "727301350000040000000010",
            "727301360000000000000010",
            "727301360000040000000008",
            "72730136000004000000001000",
        ] {
            assert!(diff(&hex(invalid), b"contents").is_err(), "{invalid}");
        }
    }

    #[test]
    fn truncated_and_invalid_delta_cannot_publish_partial_contents() {
        for invalid in [
            "",
            "72730235",
            "72730236",
            "727302360141",
            "727302364201",
            "7273023642010041",
            "727302364500",
            "7273023655",
            "727302360001",
        ] {
            assert!(apply(b"basis", &hex(invalid)).is_err(), "{invalid}");
        }
    }

    #[test]
    fn copy_out_of_bounds_and_u64_overflow_are_rejected() {
        for invalid in [
            "7273023645060100",
            "7273023645000600",
            "7273023654ffffffffffffffff000000000000000100",
        ] {
            assert!(apply(b"basis", &hex(invalid)).is_err());
        }
    }

    #[test]
    fn oversized_output_is_rejected_without_allocating_declared_size() {
        let delta = hex("72730236431000000100"); // 256 MiB + 1 literal declaration.
        let error = apply(b"", &delta).unwrap_err();
        assert!(error.contains("limit"));
    }

    #[test]
    fn weak_collision_does_not_copy_wrong_basis() {
        // These different 3-byte blocks have equal sum and weighted sum.
        let basis = [10, 20, 30];
        let new = [11, 18, 31];
        let delta = diff(&signature(&basis, 3), &new).unwrap();
        assert_eq!(apply(&basis, &delta).unwrap(), new);
        assert_eq!(&delta[..5], &hex("7273023603"));
    }

    #[test]
    fn large_basis_signature_can_reuse_a_block_above_256_mib() {
        let zero = signature(&[0; 1024], 1024);
        let last = signature(b"tail", 1024);
        let mut sig = zero[..12].to_vec();
        for _ in 0..262144 {
            sig.extend_from_slice(&zero[12..]);
        }
        sig.extend_from_slice(&last[12..]);
        assert_eq!(diff(&sig, b"tail").unwrap(), hex("727302364d100000000400"));
    }
}
