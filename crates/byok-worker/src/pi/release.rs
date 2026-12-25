//! The pinned release of pi-runtime, from its published `manifest.json`.
//!
//! One file is the single source of truth for both this driver and CI: replace `manifest.json`
//! verbatim from a release of `aimpact-inc/pi-runtime` to upgrade.

use super::unavailable;
use byok_runtime::{OpenError, SessionRef, UnavailableCause};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::Path;
use std::sync::LazyLock;

pub(super) const CONTRACT_VERSION: u64 = 1;
const MAX_HEADER_BYTES: u64 = 65_536;
const HASH_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    version: String,
    commit: String,
    contract_version: u64,
    archives: BTreeMap<String, Archive>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Archive {
    target: String,
    #[cfg_attr(not(test), allow(dead_code))]
    sha256: String,
    #[cfg_attr(not(test), allow(dead_code))]
    executable_sha256: String,
    code_sha256: String,
}

/// What this platform expects from the pinned release of pi-runtime.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Pinned {
    pub(super) version: String,
    pub(super) commit: String,
    pub(super) contract_version: u64,
    pub(super) target: String,
    pub(super) code_sha256: String,
}

fn manifest() -> &'static Manifest {
    static MANIFEST: LazyLock<Manifest> = LazyLock::new(|| {
        serde_json::from_str(include_str!("manifest.json"))
            .expect("the file is part of the program")
    });
    &MANIFEST
}

fn current_target() -> Option<&'static str> {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        Some("aarch64-apple-darwin")
    }
    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    {
        Some("x86_64-apple-darwin")
    }
    #[cfg(all(target_os = "windows", target_arch = "x86_64", target_env = "msvc"))]
    {
        Some("x86_64-pc-windows-msvc")
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
    {
        Some("x86_64-unknown-linux-gnu")
    }
    #[cfg(not(any(
        all(target_os = "macos", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "windows", target_arch = "x86_64", target_env = "msvc"),
        all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"),
    )))]
    {
        None
    }
}

fn for_target(manifest: &Manifest, target: &str) -> Option<Pinned> {
    let archive = manifest
        .archives
        .values()
        .find(|archive| archive.target == target)?;
    Some(Pinned {
        version: manifest.version.clone(),
        commit: manifest.commit.clone(),
        contract_version: manifest.contract_version,
        target: archive.target.clone(),
        code_sha256: archive.code_sha256.clone(),
    })
}

/// The pinned release for this build target, or `Unavailable` on a platform without a published
/// archive.
pub(super) fn current() -> Result<&'static Pinned, OpenError> {
    static CURRENT: LazyLock<Option<Pinned>> = LazyLock::new(|| {
        let target = current_target()?;
        for_target(manifest(), target)
    });
    CURRENT.as_ref().ok_or_else(|| {
        unavailable(
            UnavailableCause::Unrecognized,
            "there is no pinned pi-runtime release for this platform",
        )
    })
}

fn unrecognized(reason: impl AsRef<str>) -> OpenError {
    unavailable(UnavailableCause::Unrecognized, reason.as_ref())
}

fn not_executable(error: impl ToString) -> OpenError {
    unavailable(UnavailableCause::NotExecutable, &error.to_string())
}

fn read_u16_le(bytes: &[u8], off: usize) -> Result<u16, OpenError> {
    let slice = bytes
        .get(off..off + 2)
        .ok_or_else(|| unrecognized("truncated executable header"))?;
    Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

fn read_u32_le(bytes: &[u8], off: usize) -> Result<u32, OpenError> {
    let slice = bytes
        .get(off..off + 4)
        .ok_or_else(|| unrecognized("truncated executable header"))?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64_le(bytes: &[u8], off: usize) -> Result<u64, OpenError> {
    let slice = bytes
        .get(off..off + 8)
        .ok_or_else(|| unrecognized("truncated executable header"))?;
    Ok(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

fn hash_stream(
    file: &mut File,
    prefix: &[u8],
    read_start: u64,
    read_end: u64,
    zero_pad: usize,
) -> Result<String, OpenError> {
    let mut hasher = Sha256::new();
    hasher.update(prefix);
    let mut remaining = read_end
        .checked_sub(read_start)
        .ok_or_else(|| unrecognized("invalid executable body bounds"))?;
    file.seek(SeekFrom::Start(read_start))
        .map_err(not_executable)?;
    let mut buffer = [0_u8; HASH_BUFFER_BYTES];
    while remaining > 0 {
        let want = remaining.min(buffer.len() as u64) as usize;
        let count = file.read(&mut buffer[..want]).map_err(not_executable)?;
        if count == 0 {
            return Err(not_executable("unexpected end of file"));
        }
        hasher.update(&buffer[..count]);
        remaining -= count as u64;
    }
    if zero_pad > 0 {
        let zeros = [0_u8; 16];
        let pad = zeros
            .get(..zero_pad)
            .ok_or_else(|| unrecognized("invalid executable alignment padding"))?;
        hasher.update(pad);
    }
    Ok(hex(&hasher.finalize()))
}

fn compute_macho_code_sha256(
    file: &mut File,
    file_len: u64,
    expected_cpu: u32,
    page_size: u64,
) -> Result<String, OpenError> {
    if file_len < 32 {
        return Err(unrecognized("truncated Mach-O header"));
    }
    let mut header = [0_u8; 32];
    file.seek(SeekFrom::Start(0)).map_err(not_executable)?;
    file.read_exact(&mut header).map_err(not_executable)?;
    let magic = read_u32_le(&header, 0)?;
    let cputype = read_u32_le(&header, 4)?;
    if magic != 0xfeed_facf || cputype != expected_cpu {
        return Err(unrecognized("wrong Mach-O magic or CPU type"));
    }
    let ncmds = read_u32_le(&header, 16)?;
    let sizeofcmds = read_u32_le(&header, 20)?;
    if ncmds < 1 || !(8..=MAX_HEADER_BYTES).contains(&u64::from(sizeofcmds)) {
        return Err(unrecognized("invalid Mach-O load commands range"));
    }
    let prefix_len_u64 = 32_u64
        .checked_add(u64::from(sizeofcmds))
        .ok_or_else(|| unrecognized("invalid Mach-O load commands size"))?;
    if prefix_len_u64 > file_len {
        return Err(unrecognized("Mach-O load commands exceed file length"));
    }
    let prefix_len = usize::try_from(prefix_len_u64)
        .map_err(|_| unrecognized("Mach-O load commands overflow"))?;
    let mut prefix = vec![0_u8; prefix_len];
    prefix[..32].copy_from_slice(&header);
    file.read_exact(&mut prefix[32..]).map_err(not_executable)?;

    let mut off = 32_usize;
    let mut linkedit: Option<(usize, u64, u64)> = None;
    let mut code_sig: Option<(usize, u64, u64)> = None;
    for idx in 0..ncmds {
        if off.checked_add(8).is_none_or(|end| end > prefix_len) {
            return Err(unrecognized("truncated Mach-O load command"));
        }
        let cmd = read_u32_le(&prefix, off)?;
        let cmdsize_u32 = read_u32_le(&prefix, off + 4)?;
        let cmdsize =
            usize::try_from(cmdsize_u32).map_err(|_| unrecognized("Mach-O cmdsize overflow"))?;
        if cmdsize < 8
            || cmdsize % 8 != 0
            || off.checked_add(cmdsize).is_none_or(|end| end > prefix_len)
        {
            return Err(unrecognized("invalid Mach-O load command size"));
        }
        if cmd == 0x19 {
            if cmdsize < 72 {
                return Err(unrecognized("short LC_SEGMENT_64 command"));
            }
            let raw_name = &prefix[off + 8..off + 24];
            let segname = raw_name
                .iter()
                .position(|&b| b == 0)
                .map_or(raw_name, |end| &raw_name[..end]);
            let fileoff = read_u64_le(&prefix, off + 40)?;
            let filesize = read_u64_le(&prefix, off + 48)?;
            if segname == b"__LINKEDIT" {
                if linkedit.is_some() {
                    return Err(unrecognized("duplicate __LINKEDIT segment"));
                }
                linkedit = Some((off, fileoff, filesize));
            } else if filesize > 0
                && fileoff
                    .checked_add(filesize)
                    .is_none_or(|end| end > file_len)
            {
                return Err(unrecognized("Mach-O segment out of bounds"));
            }
        } else if cmd == 0x1d {
            if cmdsize != 16 || idx + 1 != ncmds || code_sig.is_some() {
                return Err(unrecognized("invalid LC_CODE_SIGNATURE position or size"));
            }
            let dataoff = u64::from(read_u32_le(&prefix, off + 8)?);
            let datasize = u64::from(read_u32_le(&prefix, off + 12)?);
            code_sig = Some((off, dataoff, datasize));
        }
        off += cmdsize;
    }
    if off != prefix_len {
        return Err(unrecognized("Mach-O load command mismatch"));
    }
    let Some((le_off, le_fileoff, le_filesize)) = linkedit else {
        return Err(unrecognized("missing __LINKEDIT segment"));
    };
    if le_fileoff < prefix_len_u64 || le_fileoff.checked_add(le_filesize) != Some(file_len) {
        return Err(unrecognized("Mach-O __LINKEDIT does not end at EOF"));
    }

    let (read_end, pad) = if let Some((cs_off, dataoff, datasize)) = code_sig {
        if dataoff < le_fileoff
            || dataoff % 16 != 0
            || dataoff.checked_add(datasize) != Some(file_len)
        {
            return Err(unrecognized("invalid LC_CODE_SIGNATURE bounds"));
        }
        prefix[16..20].copy_from_slice(&(ncmds - 1).to_le_bytes());
        prefix[20..24].copy_from_slice(&(sizeofcmds - 16).to_le_bytes());
        prefix[cs_off..cs_off + 16].fill(0);
        (dataoff, 0_usize)
    } else {
        (file_len, ((16 - (file_len % 16)) % 16) as usize)
    };

    let canon_end = read_end
        .checked_add(pad as u64)
        .ok_or_else(|| unrecognized("Mach-O canonical size overflow"))?;
    let canon_le_fs = canon_end
        .checked_sub(le_fileoff)
        .ok_or_else(|| unrecognized("invalid canonical __LINKEDIT size"))?;
    let canon_le_vms = canon_le_fs
        .div_ceil(page_size)
        .checked_mul(page_size)
        .ok_or_else(|| unrecognized("canonical __LINKEDIT vmsize overflow"))?;
    prefix[le_off + 32..le_off + 40].copy_from_slice(&canon_le_vms.to_le_bytes());
    prefix[le_off + 48..le_off + 56].copy_from_slice(&canon_le_fs.to_le_bytes());

    hash_stream(file, &prefix, prefix_len_u64, read_end, pad)
}

fn compute_pe32_plus_code_sha256(file: &mut File, file_len: u64) -> Result<String, OpenError> {
    if file_len < 64 {
        return Err(unrecognized("truncated PE header"));
    }
    let mut dos = [0_u8; 64];
    file.seek(SeekFrom::Start(0)).map_err(not_executable)?;
    file.read_exact(&mut dos).map_err(not_executable)?;
    if &dos[0..2] != b"MZ" {
        return Err(unrecognized("missing MZ signature"));
    }
    let pe_off = u64::from(read_u32_le(&dos, 0x3c)?);
    if !(64..=MAX_HEADER_BYTES).contains(&pe_off)
        || pe_off.checked_add(24).is_none_or(|end| end > file_len)
    {
        return Err(unrecognized("invalid PE header offset"));
    }
    let mut coff = [0_u8; 24];
    file.seek(SeekFrom::Start(pe_off)).map_err(not_executable)?;
    file.read_exact(&mut coff).map_err(not_executable)?;
    let machine = read_u16_le(&coff, 4)?;
    let nsec = read_u16_le(&coff, 6)?;
    let sym_ptr = read_u32_le(&coff, 12)?;
    let nsym = read_u32_le(&coff, 16)?;
    let opt_sz = read_u16_le(&coff, 20)?;
    if &coff[0..4] != b"PE\0\0"
        || machine != 0x8664
        || !(1..=96).contains(&nsec)
        || sym_ptr != 0
        || nsym != 0
        || !(152..=4096).contains(&opt_sz)
    {
        return Err(unrecognized("invalid PE COFF header"));
    }
    let opt = usize::try_from(pe_off)
        .ok()
        .and_then(|base| base.checked_add(24))
        .ok_or_else(|| unrecognized("PE optional header overflow"))?;
    let sec_tab = opt
        .checked_add(usize::from(opt_sz))
        .ok_or_else(|| unrecognized("PE section table overflow"))?;
    let hdr_len = sec_tab
        .checked_add(usize::from(nsec) * 40)
        .ok_or_else(|| unrecognized("PE header length overflow"))?;
    let hdr_len_u64 = hdr_len as u64;
    if hdr_len_u64 > MAX_HEADER_BYTES || hdr_len_u64 > file_len {
        return Err(unrecognized("invalid PE header length"));
    }
    let mut prefix = vec![0_u8; hdr_len];
    file.seek(SeekFrom::Start(0)).map_err(not_executable)?;
    file.read_exact(&mut prefix).map_err(not_executable)?;
    if read_u16_le(&prefix, opt)? != 0x020b {
        return Err(unrecognized("expected PE32+ optional header"));
    }
    let size_of_headers = u64::from(read_u32_le(&prefix, opt + 60)?);
    let num_rva = read_u32_le(&prefix, opt + 108)?;
    if size_of_headers < hdr_len_u64 || size_of_headers > file_len || num_rva < 5 {
        return Err(unrecognized("invalid PE optional header"));
    }
    let cert_off = u64::from(read_u32_le(&prefix, opt + 144)?);
    let cert_sz = u64::from(read_u32_le(&prefix, opt + 148)?);
    let mut max_raw_end = size_of_headers;
    for sec in 0..usize::from(nsec) {
        let so = sec_tab + sec * 40;
        let raw_sz = u64::from(read_u32_le(&prefix, so + 16)?);
        let raw_ptr = u64::from(read_u32_le(&prefix, so + 20)?);
        if raw_sz > 0 {
            if raw_ptr < size_of_headers {
                return Err(unrecognized("PE section overlaps headers"));
            }
            let sec_end = raw_ptr
                .checked_add(raw_sz)
                .ok_or_else(|| unrecognized("PE section offset overflow"))?;
            if sec_end > file_len {
                return Err(unrecognized("PE section out of bounds"));
            }
            max_raw_end = max_raw_end.max(sec_end);
        }
    }
    let (read_end, pad) = if cert_off == 0 && cert_sz == 0 {
        if file_len != max_raw_end {
            return Err(unrecognized("unexpected PE trailing overlay"));
        }
        (file_len, ((8 - (file_len % 8)) % 8) as usize)
    } else {
        let aligned_end = max_raw_end
            .div_ceil(8)
            .checked_mul(8)
            .ok_or_else(|| unrecognized("PE certificate alignment overflow"))?;
        if cert_off != aligned_end
            || cert_sz == 0
            || cert_off.checked_add(cert_sz) != Some(file_len)
        {
            return Err(unrecognized("invalid PE certificate table bounds"));
        }
        (cert_off, 0_usize)
    };
    prefix[opt + 64..opt + 68].fill(0);
    prefix[opt + 144..opt + 152].fill(0);
    hash_stream(file, &prefix, hdr_len_u64, read_end, pad)
}

fn compute_elf64_code_sha256(file: &mut File, file_len: u64) -> Result<String, OpenError> {
    if file_len < 64 {
        return Err(unrecognized("truncated ELF64 header"));
    }
    let mut header = [0_u8; 64];
    file.seek(SeekFrom::Start(0)).map_err(not_executable)?;
    file.read_exact(&mut header).map_err(not_executable)?;
    if &header[0..6] != b"\x7fELF\x02\x01" || &header[18..20] != b"\x3e\x00" {
        return Err(unrecognized("wrong ELF64 magic or architecture"));
    }
    hash_stream(file, &header, 64, file_len, 0)
}

fn compute_code_sha256(file: &mut File, file_len: u64, target: &str) -> Result<String, OpenError> {
    match target {
        "aarch64-apple-darwin" => compute_macho_code_sha256(file, file_len, 0x0100_000c, 0x4000),
        "x86_64-apple-darwin" => compute_macho_code_sha256(file, file_len, 0x0100_0007, 0x1000),
        "x86_64-pc-windows-msvc" => compute_pe32_plus_code_sha256(file, file_len),
        "x86_64-unknown-linux-gnu" => compute_elf64_code_sha256(file, file_len),
        other => Err(unrecognized(format!("unsupported target: {other}"))),
    }
}

/// Checks the signing-invariant executable digest before spawning it, and checks execute bits on
/// Unix.
pub(super) fn check_executable(path: &Path, expected: &Pinned) -> Result<(), OpenError> {
    let mut file = File::open(path).map_err(not_executable)?;
    let metadata = file.metadata().map_err(not_executable)?;
    let actual = compute_code_sha256(&mut file, metadata.len(), &expected.target)?;
    if actual != expected.code_sha256 {
        let reason = format!(
            "the program does not match pi-runtime {} ({}): expected code sha256:{}, got sha256:{actual}",
            expected.version, expected.target, expected.code_sha256
        );
        return Err(unavailable(UnavailableCause::Unrecognized, &reason));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Err(unavailable(
                UnavailableCause::NotExecutable,
                "the program is not executable",
            ));
        }
    }
    Ok(())
}

/// Checks the RPC handshake frame against the expected protocol, session and pinned build.
pub(super) fn verify_ready(
    ready: &Value,
    session: &SessionRef,
    pinned: Option<&Pinned>,
) -> Result<(), String> {
    let contract = pinned.map_or(CONTRACT_VERSION, |pin| pin.contract_version);
    let spoken = ["protocol", "profile", "version", "contractVersion"];
    let spoken = json!(spoken.map(|part| &ready[part]));
    if spoken != json!(["rpi", "host", 1, contract]) || ready["sessionId"] != session.0 {
        return Err(format!("the program speaks another protocol: {spoken}"));
    }
    let Some(pin) = pinned else {
        return Ok(());
    };
    let build = &ready["build"];
    let matches = build["version"].as_str() == Some(pin.version.as_str())
        && build["target"].as_str() == Some(pin.target.as_str())
        && build["commit"].as_str() == Some(pin.commit.as_str())
        && build["dirty"].as_bool() == Some(false);
    if !matches {
        return Err(format!("the program reported another build: {build}"));
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(text, "{byte:02x}");
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn is_hex(text: &str, length: usize) -> bool {
        text.len() == length
            && text
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }

    fn make_macho(cputype: u32, page_size: u64, payload: &[u8], sig: Option<&[u8]>) -> Vec<u8> {
        let text_len = 64_u64;
        let has_sig = sig.is_some();
        let ncmds = if has_sig { 3_u32 } else { 2_u32 };
        let sizeofcmds = 72_u32 + 72_u32 + if has_sig { 16_u32 } else { 0_u32 };
        let hdr_total = 32 + sizeofcmds as usize;
        let text_fileoff = 0x400_u64;
        assert!(hdr_total <= text_fileoff as usize);
        let le_fileoff = text_fileoff + text_len;
        let mut le_body = payload.to_vec();
        let dataoff = if let Some(sig_bytes) = sig {
            let unpadded = le_fileoff + payload.len() as u64;
            let pad = ((16 - (unpadded % 16)) % 16) as usize;
            le_body.extend(std::iter::repeat_n(0_u8, pad));
            le_body.extend_from_slice(sig_bytes);
            Some(u32::try_from(unpadded + pad as u64).unwrap())
        } else {
            None
        };
        let le_filesize = le_body.len() as u64;
        let le_vmsize = le_filesize.div_ceil(page_size) * page_size;

        let mut out = Vec::new();
        out.extend_from_slice(&0xfeed_facf_u32.to_le_bytes());
        out.extend_from_slice(&cputype.to_le_bytes());
        out.extend_from_slice(&0_u32.to_le_bytes());
        out.extend_from_slice(&2_u32.to_le_bytes());
        out.extend_from_slice(&ncmds.to_le_bytes());
        out.extend_from_slice(&sizeofcmds.to_le_bytes());
        out.extend_from_slice(&0_u32.to_le_bytes());
        out.extend_from_slice(&0_u32.to_le_bytes());

        let push_seg = |buf: &mut Vec<u8>, name: &[u8], vms: u64, fo: u64, fs: u64| {
            let mut segname = [0_u8; 16];
            segname[..name.len()].copy_from_slice(name);
            buf.extend_from_slice(&0x19_u32.to_le_bytes());
            buf.extend_from_slice(&72_u32.to_le_bytes());
            buf.extend_from_slice(&segname);
            buf.extend_from_slice(&0_u64.to_le_bytes());
            buf.extend_from_slice(&vms.to_le_bytes());
            buf.extend_from_slice(&fo.to_le_bytes());
            buf.extend_from_slice(&fs.to_le_bytes());
            buf.extend_from_slice(&0_u32.to_le_bytes());
            buf.extend_from_slice(&0_u32.to_le_bytes());
            buf.extend_from_slice(&0_u32.to_le_bytes());
            buf.extend_from_slice(&0_u32.to_le_bytes());
        };
        push_seg(&mut out, b"__TEXT", text_len, text_fileoff, text_len);
        push_seg(&mut out, b"__LINKEDIT", le_vmsize, le_fileoff, le_filesize);
        if let (Some(off), Some(sig_bytes)) = (dataoff, sig) {
            out.extend_from_slice(&0x1d_u32.to_le_bytes());
            out.extend_from_slice(&16_u32.to_le_bytes());
            out.extend_from_slice(&off.to_le_bytes());
            out.extend_from_slice(&u32::try_from(sig_bytes.len()).unwrap().to_le_bytes());
        }
        out.resize(text_fileoff as usize, 0);
        out.extend(std::iter::repeat_n(0x90_u8, text_len as usize));
        out.extend_from_slice(&le_body);
        out
    }

    fn make_pe32_plus(section_data: &[u8], cert: Option<&[u8]>) -> Vec<u8> {
        let pe_off = 0x80_usize;
        let opt_sz = 0xf0_usize;
        let nsec = 1_usize;
        let size_of_headers = 0x400_usize;
        let raw_ptr = size_of_headers;
        let max_raw_end = raw_ptr + section_data.len();

        let mut out = vec![0_u8; size_of_headers];
        out[0..2].copy_from_slice(b"MZ");
        out[0x3c..0x40].copy_from_slice(&(pe_off as u32).to_le_bytes());
        out[pe_off..pe_off + 4].copy_from_slice(b"PE\0\0");
        out[pe_off + 4..pe_off + 6].copy_from_slice(&0x8664_u16.to_le_bytes());
        out[pe_off + 6..pe_off + 8].copy_from_slice(&(nsec as u16).to_le_bytes());
        out[pe_off + 20..pe_off + 22].copy_from_slice(&(opt_sz as u16).to_le_bytes());
        let opt = pe_off + 24;
        out[opt..opt + 2].copy_from_slice(&0x020b_u16.to_le_bytes());
        out[opt + 60..opt + 64].copy_from_slice(&(size_of_headers as u32).to_le_bytes());
        out[opt + 108..opt + 112].copy_from_slice(&16_u32.to_le_bytes());
        let sec_tab = opt + opt_sz;
        out[sec_tab..sec_tab + 5].copy_from_slice(b".text");
        out[sec_tab + 16..sec_tab + 20].copy_from_slice(&(section_data.len() as u32).to_le_bytes());
        out[sec_tab + 20..sec_tab + 24].copy_from_slice(&(raw_ptr as u32).to_le_bytes());
        out.extend_from_slice(section_data);
        if let Some(cert_bytes) = cert {
            let pad = (8 - (max_raw_end % 8)) % 8;
            let cert_off = max_raw_end + pad;
            out[opt + 64..opt + 68].copy_from_slice(&0x1234_5678_u32.to_le_bytes());
            out[opt + 144..opt + 148].copy_from_slice(&(cert_off as u32).to_le_bytes());
            out[opt + 148..opt + 152].copy_from_slice(&(cert_bytes.len() as u32).to_le_bytes());
            out.extend(std::iter::repeat_n(0_u8, pad));
            out.extend_from_slice(cert_bytes);
        }
        out
    }

    fn make_elf64(body: &[u8]) -> Vec<u8> {
        let mut out = vec![0_u8; 64];
        out[0..6].copy_from_slice(b"\x7fELF\x02\x01");
        out[18..20].copy_from_slice(&0x3e_u16.to_le_bytes());
        out.extend_from_slice(body);
        out
    }

    fn digest_bytes(bytes: &[u8], target: &str) -> Result<String, OpenError> {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("bin");
        fs::write(&file_path, bytes).unwrap();
        let mut file = File::open(&file_path).unwrap();
        let len = file.metadata().unwrap().len();
        compute_code_sha256(&mut file, len, target)
    }

    #[test]
    fn the_manifest_covers_all_four_targets() {
        let manifest = manifest();
        assert_eq!(manifest.contract_version, CONTRACT_VERSION);
        assert!(is_hex(&manifest.commit, 40), "{}", manifest.commit);
        for target in [
            "aarch64-apple-darwin",
            "x86_64-apple-darwin",
            "x86_64-pc-windows-msvc",
            "x86_64-unknown-linux-gnu",
        ] {
            let pinned = for_target(manifest, target).expect(target);
            assert_eq!(pinned.version, manifest.version);
            assert!(is_hex(&pinned.code_sha256, 64), "{target}");
        }
        for (name, archive) in &manifest.archives {
            assert!(is_hex(&archive.sha256, 64), "{name}");
            assert!(is_hex(&archive.executable_sha256, 64), "{name}");
            assert!(is_hex(&archive.code_sha256, 64), "{name}");
            if archive.target == "x86_64-unknown-linux-gnu" {
                assert_eq!(archive.code_sha256, archive.executable_sha256, "{name}");
            }
        }
        if current_target().is_some() {
            assert!(current().is_ok());
        }
    }

    #[test]
    fn executable_check_requires_matching_digest_and_execute_permission() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("pi-runtime");
        let bytes = make_elf64(b"pinned pi binary");
        fs::write(&file, &bytes).unwrap();
        let pinned = Pinned {
            version: "0.1.3".into(),
            commit: "a".repeat(40),
            contract_version: CONTRACT_VERSION,
            target: "x86_64-unknown-linux-gnu".into(),
            code_sha256: hex(&Sha256::digest(&bytes)),
        };

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
            let err = check_executable(&file, &pinned).unwrap_err();
            assert!(
                matches!(
                    err,
                    OpenError::Unavailable(ref why) if why.cause == UnavailableCause::NotExecutable
                ),
                "{err}"
            );
            fs::set_permissions(&file, fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert!(check_executable(&file, &pinned).is_ok());

        fs::write(&file, make_elf64(b"tampered pi binary")).unwrap();
        let err = check_executable(&file, &pinned).unwrap_err();
        assert!(
            matches!(
                err,
                OpenError::Unavailable(ref why) if why.cause == UnavailableCause::Unrecognized
            ),
            "{err}"
        );
    }

    #[test]
    fn macho_code_digest_is_invariant_across_signing_and_rejects_tampering() {
        for (target, cputype, page_size) in [
            ("aarch64-apple-darwin", 0x0100_000c, 0x4000),
            ("x86_64-apple-darwin", 0x0100_0007, 0x1000),
        ] {
            let unsigned = make_macho(cputype, page_size, b"linkedit!", None);
            let signed_a = make_macho(cputype, page_size, b"linkedit!", Some(&[0xaa; 50]));
            let signed_b = make_macho(cputype, page_size, b"linkedit!", Some(&[0xbb; 1000]));
            let expected = digest_bytes(&unsigned, target).unwrap();
            assert_eq!(expected, digest_bytes(&signed_a, target).unwrap());
            assert_eq!(expected, digest_bytes(&signed_b, target).unwrap());

            let mut tampered = signed_a.clone();
            tampered[0x405] ^= 0x01;
            assert_ne!(expected, digest_bytes(&tampered, target).unwrap());

            let mut trailing = signed_a;
            trailing.push(0);
            assert!(matches!(
                digest_bytes(&trailing, target),
                Err(OpenError::Unavailable(ref why)) if why.cause == UnavailableCause::Unrecognized
            ));
        }

        #[cfg(target_os = "macos")]
        {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("hello.c");
            fs::write(&src, "int main(void) { return 0; }\n").unwrap();
            let ent = dir.path().join("ent.plist");
            fs::write(
                &ent,
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \
                 \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\
                 <plist version=\"1.0\"><dict>\
                 <key>com.apple.security.cs.allow-unsigned-executable-memory</key><true/>\
                 </dict></plist>",
            )
            .unwrap();
            for (arch, target) in [
                ("arm64", "aarch64-apple-darwin"),
                ("x86_64", "x86_64-apple-darwin"),
            ] {
                let orig = dir.path().join(format!("bin-{arch}"));
                let ok = std::process::Command::new("clang")
                    .args(["-arch", arch])
                    .arg(&src)
                    .arg("-o")
                    .arg(&orig)
                    .status()
                    .unwrap();
                assert!(ok.success());
                let orig_bytes = fs::read(&orig).unwrap();
                let expected = digest_bytes(&orig_bytes, target).unwrap();

                let signed = dir.path().join(format!("bin-{arch}-signed"));
                fs::write(&signed, &orig_bytes).unwrap();
                let ok = std::process::Command::new("/usr/bin/codesign")
                    .args(["--force", "--options", "runtime", "--entitlements"])
                    .arg(&ent)
                    .args(["--identifier", "com.aimpact.test", "--sign", "-"])
                    .arg(&signed)
                    .status()
                    .unwrap();
                assert!(ok.success());
                let signed_bytes = fs::read(&signed).unwrap();
                assert_ne!(orig_bytes, signed_bytes);
                assert_eq!(expected, digest_bytes(&signed_bytes, target).unwrap());

                let mut tampered = signed_bytes;
                tampered[0x1000] ^= 0x01;
                let tampered_path = dir.path().join(format!("bin-{arch}-tampered"));
                fs::write(&tampered_path, tampered).unwrap();
                let ok = std::process::Command::new("/usr/bin/codesign")
                    .args(["--force", "--sign", "-"])
                    .arg(&tampered_path)
                    .status()
                    .unwrap();
                assert!(ok.success());
                assert_ne!(
                    expected,
                    digest_bytes(&fs::read(&tampered_path).unwrap(), target).unwrap()
                );
            }
        }
    }

    #[test]
    fn pe_code_digest_is_invariant_across_authenticode_and_rejects_tampering() {
        let target = "x86_64-pc-windows-msvc";
        let unsigned = make_pe32_plus(&[0xc3; 35], None);
        let signed = make_pe32_plus(&[0xc3; 35], Some(&[8, 0, 0, 0, 0, 2, 2, 0]));
        let expected = digest_bytes(&unsigned, target).unwrap();
        assert_eq!(expected, digest_bytes(&signed, target).unwrap());

        let mut tampered = signed.clone();
        tampered[0x400 + 5] ^= 0xff;
        assert_ne!(expected, digest_bytes(&tampered, target).unwrap());

        for mut extra in [signed, unsigned] {
            extra.push(0);
            assert!(matches!(
                digest_bytes(&extra, target),
                Err(OpenError::Unavailable(ref why)) if why.cause == UnavailableCause::Unrecognized
            ));
        }
    }

    #[test]
    fn ready_check_requires_exact_clean_build() {
        let session = SessionRef("s-1".into());
        let pinned = Pinned {
            version: "0.1.0".into(),
            commit: "54b1cadfea697639cbfaaa1f5dd9b2c332e73136".into(),
            contract_version: 1,
            target: "aarch64-apple-darwin".into(),
            code_sha256: "0".repeat(64),
        };
        let good = json!({
            "type": "ready",
            "protocol": "rpi",
            "profile": "host",
            "version": 1,
            "contractVersion": 1,
            "sessionId": "s-1",
            "build": {
                "version": "0.1.0",
                "target": "aarch64-apple-darwin",
                "commit": "54b1cadfea697639cbfaaa1f5dd9b2c332e73136",
                "dirty": false,
            }
        });
        assert!(verify_ready(&good, &session, Some(&pinned)).is_ok());

        for mut bad in [
            {
                let mut f = good.clone();
                f["build"]["version"] = "0.1.1".into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["target"] = "x86_64-apple-darwin".into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["commit"] = "b".repeat(40).into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["dirty"] = true.into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["dirty"] = Value::Null;
                f
            },
            {
                let mut f = good.clone();
                f.as_object_mut().unwrap().remove("build");
                f
            },
            {
                let mut f = good.clone();
                f["contractVersion"] = 2.into();
                f
            },
        ] {
            assert!(
                verify_ready(&bad, &session, Some(&pinned)).is_err(),
                "{bad}"
            );
            bad["sessionId"] = "other".into();
            assert!(verify_ready(&bad, &session, None).is_err());
        }
    }
}
