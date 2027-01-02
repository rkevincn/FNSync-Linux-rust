//! Stream the raw NAS protocol bodies with independent length and fingerprint checks.
use super::{require_new, upload_generation, RemoteFile, RequestScope, SyncClient};
use crate::sync::{
    delta,
    gateway::Endpoint,
    remote::{RemoteEntry, TransferStats},
};
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::path::Path;

type Reply = ureq::http::Response<ureq::Body>;

struct NativeReceipt {
    content_hash: Option<crate::sync::remote::ContentHash>,
    revision: Option<crate::sync::remote::ServerRevision>,
}
impl NativeReceipt {
    fn from_reply(reply: &Reply) -> Result<Self, String> {
        Ok(Self {
            content_hash: single_header(reply, "x-sync-content-hash")?.map(crate::sync::remote::ContentHash::parse).transpose()?,
            revision: crate::sync::remote::ServerRevision::parse(single_header(reply, "x-sync-epoch")?, single_header(reply, "x-sync-id")?)?,
        })
    }
}

#[derive(Clone)]
pub(super) struct CanonicalFingerprint {
    size: u64,
    server_signature: String,
    canonical: String,
    content_hash: Option<String>,
}

fn io_error(e: io::Error) -> String {
    crate::sync::local_error::describe(e)
}

fn scratch() -> Result<File, String> {
    let dir = crate::session::config_dir().join("transfer-tmp");
    std::fs::create_dir_all(&dir).map_err(io_error)?;
    tempfile::tempfile_in(dir).map_err(io_error)
}

fn upload_snapshot(source: &mut File) -> Result<(File, String), String> {
    source.rewind().map_err(io_error)?;
    let mut snapshot = scratch()?;
    let mut bytes = [0; 65536];
    loop {
        crate::traffic::checkpoint().map_err(io_error)?;
        let n = source.read(&mut bytes).map_err(io_error)?;
        if n == 0 { break; }
        snapshot.write_all(&bytes[..n]).map_err(io_error)?;
    }
    let hash = super::upload_journal::hash_file(&mut snapshot)?;
    if super::upload_journal::hash_file(source)? != hash { return Err("复制上传源期间本地内容改变".into()); }
    Ok((snapshot, hash))
}

pub(super) fn signature_body(source: Option<&mut File>) -> Result<File, String> {
    let mut file = scratch()?;
    if let Some(source) = source {
        source.rewind().map_err(io_error)?;
        delta::signature_to(source, 1024, &mut file).map_err(io_error)?;
    } else {
        file.write_all(&delta::signature(b"", 1024))
            .map_err(io_error)?;
    }
    Ok(file)
}

fn header<'a>(r: &'a Reply, name: &str) -> Option<&'a str> {
    r.headers().get(name).and_then(|h| h.to_str().ok())
}
fn single_header<'a>(reply: &'a Reply, name: &str) -> Result<Option<&'a str>, String> {
    let mut values = reply.headers().get_all(name).iter();
    let value = values.next();
    if values.next().is_some() { return Err(format!("远端响应字段重复：{name}")); }
    value.map(|value| value.to_str().map_err(|_| format!("远端响应字段编码无效：{name}"))).transpose()
}
fn number(r: &Reply, name: &str) -> Result<u64, String> {
    single_header(r, name)?
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("远端响应缺少有效的 {name}"))
}
fn size(file: &File) -> Result<u64, String> {
    Ok(file.metadata().map_err(io_error)?.len())
}

#[cfg(unix)]
type SourceIdentity = (u64, u64, u64, i64, i64, i64, i64);
#[cfg(not(unix))]
type SourceIdentity = (u64, Option<std::time::SystemTime>);

#[cfg(unix)]
fn source_identity(metadata: &std::fs::Metadata) -> SourceIdentity {
    use std::os::unix::fs::MetadataExt;
    (metadata.dev(), metadata.ino(), metadata.len(), metadata.mtime(), metadata.mtime_nsec(), metadata.ctime(), metadata.ctime_nsec())
}

#[cfg(not(unix))]
fn source_identity(metadata: &std::fs::Metadata) -> SourceIdentity {
    (metadata.len(), metadata.modified().ok())
}

fn verify_source_path(path: &Path, identity: &SourceIdentity, content_hash: &str) -> Result<(), String> {
    let mut file = File::open(path).map_err(io_error)?;
    if source_identity(&file.metadata().map_err(io_error)?) != *identity {
        return Err("本地上传源文件对象已替换，保留本地内容重试".into());
    }
    if super::upload_journal::hash_file(&mut file)? != content_hash {
        return Err("核验期间本地上传源改变".into());
    }
    Ok(())
}

fn signature_probe_status(reply: &Reply) -> Result<bool,String> {
    match reply.status().as_u16() {
        200 => Ok(true),
        409 if single_header(reply,"x-result")? == Some("nodiff") => Ok(false),
        status => Err(format!("原厂签名节点核验失败：HTTP {status}")),
    }
}

fn full_body_source(r: Reply) -> Result<impl Read, String> {
    if r.status().as_u16() != 409 || header(&r, "x-result") != Some("nodiff") {
        return Err(format!("全量下载失败：HTTP {}", r.status()));
    }
    Ok(r.into_body().into_reader())
}
fn copy_exact_body(mut body: impl Read, size: u64, output: &mut impl Write) -> Result<(), String> {
    if io::copy(&mut (&mut body).take(size), output).map_err(io_error)? != size
        || body.read(&mut [0]).map_err(io_error)? != 0
    {
        return Err("下载长度与远端元数据不符".into());
    }
    Ok(())
}
fn full_body(r: Reply, size: u64, output: &mut impl Write) -> Result<(), String> {
    #[cfg(test)]
    let output = &mut ObservedCanonicalBody(output);
    copy_exact_body(crate::traffic::download(full_body_source(r)?), size, output)
}
#[cfg(test)]
thread_local! { static CANONICAL_BODY_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
pub(crate) fn canonical_body_bytes() -> u64 { CANONICAL_BODY_BYTES.with(|bytes| bytes.get()) }
#[cfg(test)]
struct ObservedCanonicalBody<'a, W>(&'a mut W);
#[cfg(test)]
impl<W: Write> Write for ObservedCanonicalBody<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.0.write(bytes)?;
        CANONICAL_BODY_BYTES.with(|bytes| bytes.set(bytes.get()+written as u64));
        Ok(written)
    }
    fn flush(&mut self) -> io::Result<()> { self.0.flush() }
}
fn download_body(r: Reply, size: u64, output: &mut impl Write) -> Result<(), String> {
    let body = full_body_source(r)?;
    crate::traffic::download_phase("downloading");
    copy_exact_body(crate::traffic::download_payload(body), size, output)?;
    crate::traffic::download_phase("verifying");
    Ok(())
}

pub(super) struct Versions {
    pub(super) resume: super::resume::UploadResume,
    pub(super) server_revision: Option<crate::sync::remote::ServerRevision>,
    pub(super) file: u64,
    pub(super) content: u64,
    pub(super) generation: u64,
}
impl Versions {
    fn from_reply(r: &Reply) -> Result<Self, String> {
        let epoch = single_header(r, "x-sync-epoch")?;
        let id = single_header(r, "x-sync-id")?;
        Ok(Self {
            resume: super::resume::UploadResume::from_headers(header(r, "x-offset"), header(r, "x-diffmd5"), header(r, "x-sync-guard")),
            server_revision: crate::sync::remote::ServerRevision::parse(epoch, id)?,
            file: number(r, "x-version")?,
            content: number(r, "x-sync-content-version")?,
            generation: number(r, "x-path-generation")?,
        })
    }
}

impl SyncClient {
    pub(crate) fn remember_content(&mut self, path: &str, expected: &RemoteEntry, hash: crate::sync::remote::ContentHash) -> Result<(), String> {
        self.user_path(path)?;
        if expected.is_dir || expected.path != path[self.root.len()+1..] { return Err("原厂内容基线路径不符".into()); }
        let mut entry = expected.clone(); entry.content_hash = Some(hash);
        self.native_baselines.insert(path.into(), entry);
        Ok(())
    }

    fn enrich_content(&self, path: &str, entry: &mut RemoteEntry) {
        if let Some(known) = self.native_baselines.get(path).filter(|known| *known == entry) {
            entry.content_hash = known.content_hash.clone();
        }
    }

    /// The caller already matched the server signature to its canonical local
    /// basis. Bind that knowledge to the original observed request path.
    pub(crate) fn remember_verified_signature(&mut self, path: &str, entry: &RemoteEntry, canonical: &str) -> Result<(), String> {
        self.user_path(path)?;
        if entry.is_dir { return Ok(()); }
        let hash = |value: &str| value.len() == 64 && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !hash(canonical) { return Err("已核实的本地签名无效".into()); }
        let Some(raw) = entry.fingerprint.strip_prefix("rsync-") else {
            return if entry.fingerprint == canonical { Ok(()) } else { Err("已核实的普通签名不一致".into()) };
        };
        let (block, server_signature) = raw.split_once('-').ok_or("已核实的远端签名格式无效")?;
        if block.parse::<u32>().ok().filter(|block| *block > 0).is_none() || !hash(server_signature) {
            return Err("已核实的远端签名块或摘要无效".into());
        }
        self.canonical.insert(path.to_owned(), CanonicalFingerprint {
            size: entry.size, server_signature: server_signature.into(), canonical: canonical.into(), content_hash: None,
        });
        Ok(())
    }

    pub(super) fn listed_file(&mut self, path: &str) -> Result<RemoteFile, String> {
        self.user_path(path)?;
        let (parent, name) = path.rsplit_once('/').ok_or("文件路径无效")?;
        self.list_at(parent)?
            .into_iter()
            .find(|f| !f.is_dir && f.name == name)
            .ok_or_else(|| "远端文件不存在或是目录".into())
    }

    fn post_file(
        &mut self,
        endpoint: Endpoint,
        path: &str,
        body: &mut File,
        extras: &[(&str, String)],
    ) -> Result<Reply, String> {
        let length = size(body)?;
        super::with_auth_retry(|refresh| {
            if refresh { self.renew_sync_session()?; }
            let headers = self.headers(endpoint, path, length, extras)?;
            let response = crate::proto::http::post_file(
                &format!("{}{}", self.login.target.http_base(), endpoint.path()),
                &headers, body, self.login.verify,
            ).map_err(|e| format!("{}: {e}", endpoint.path()))?;
            self.auth_rejected.store(response.status().as_u16() == 401, std::sync::atomic::Ordering::Release);
            Ok((response.status().as_u16(), response))
        })
    }

}

/// Per-connection knowledge a signature sequence reads and extends.
#[derive(Default)]
pub(crate) struct SignatureCaches {
    /// The versions the NAS last reported for a path, for its negotiation.
    pub(super) versions: std::collections::HashMap<String,(u64,u64)>,
    /// Canonical fingerprints read from the NAS, with their content hashes.
    pub(super) canonical: std::collections::HashMap<String,CanonicalFingerprint>,
}
/// How a signature sequence sends its read-only requests. A client renews
/// a rejected session itself; an independent scope never does.
pub(crate) trait Transport {
    fn send(&mut self, method: &str, endpoint: Endpoint, path: &str, body: Vec<u8>, extras: &[(&str,String)], limit: u64)
        -> Result<crate::proto::http::Response, String>;
    fn stream(&mut self, endpoint: Endpoint, path: &str, body: &mut File, extras: &[(&str,String)]) -> Result<Reply, String>;
}
impl Transport for SyncClient {
    fn send(&mut self, method: &str, endpoint: Endpoint, path: &str, body: Vec<u8>, extras: &[(&str,String)], limit: u64)
        -> Result<crate::proto::http::Response, String> { self.request(endpoint, method, path, body, extras, limit) }
    fn stream(&mut self, endpoint: Endpoint, path: &str, body: &mut File, extras: &[(&str,String)]) -> Result<Reply, String> {
        self.post_file(endpoint, path, body, extras)
    }
}
impl Transport for RequestScope {
    fn send(&mut self, method: &str, endpoint: Endpoint, path: &str, body: Vec<u8>, extras: &[(&str,String)], limit: u64)
        -> Result<crate::proto::http::Response, String> { self.send_request(method, endpoint, path, body, extras, limit) }
    fn stream(&mut self, endpoint: Endpoint, path: &str, body: &mut File, extras: &[(&str,String)]) -> Result<Reply, String> {
        self.stream_request(endpoint, path, body, extras)
    }
}

// On 406 the NAS can return an entire unsolicited delta. Drop the response
// after the magic; only its versions are needed to request the signature.
fn signature_sequence(
    transport: &mut impl Transport,
    known: &mut std::collections::HashMap<String,(u64,u64)>,
    path: &str,
    remote_size: u64,
    probe_size: u64,
    mtime: u64,
    basis: &mut File,
) -> Result<(delta::DiskSignature, Versions), String> {
    let decision = transport.send("GET", Endpoint::Upload, path, vec![], &[("x-filesize", probe_size.to_string())], 4096)?;
    if decision.status != 200 {
        return Err(format!("读取签名预检失败：HTTP {}", decision.status));
    }
    if decision.header("x-need-rsync") != Some("true") {
        return Err("读取签名前目标状态已变".into());
    }
    let (mut version, mut content) = known.get(path).copied().unwrap_or_default();
    for _ in 0..3 {
        let mut r = transport.stream(
            Endpoint::GenSign,
            path,
            basis,
            &[
                ("x-fmtime", mtime.to_string()),
                ("x-version", version.to_string()),
                ("x-sync-base-version", content.to_string()),
            ],
        )?;
        if r.status().as_u16() == 406 {
            version = number(&r, "x-version")?;
            content = number(&r, "x-sync-content-version")?;
            let mut magic = [0; 4];
            r.body_mut()
                .as_reader()
                .read_exact(&mut magic)
                .map_err(io_error)?;
            if magic != 0x72730236u32.to_be_bytes() {
                return Err("版本协商响应无效".into());
            }
            continue;
        }
        if r.status().as_u16() != 200 {
            return Err(format!("读取远端签名失败：HTTP {}", r.status()));
        }
        let versions = Versions::from_reply(&r)?;
        let sig = delta::copy_signature(crate::traffic::download(r.into_body().into_reader()), scratch()?, remote_size)
            .map_err(io_error)?;
        known.insert(path.into(), (versions.file, versions.content));
        return Ok((sig, versions));
    }
    Err("远端文件版本持续变化".into())
}

/// Bind a native node revision to the observed signature without reading
/// the whole file or borrowing a revision from an earlier upload receipt.
fn revision_sequence(
    transport: &mut impl Transport,
    path: &str,
    size: u64,
    sig: &mut delta::DiskSignature,
    versions: &mut Versions,
    mtime: u64,
    native_server: bool,
) -> Result<(), String> {
    let needs_native = versions.server_revision.is_none() && native_server;
    if needs_native {
        sig.file.rewind().map_err(io_error)?;
        let response = transport.stream(Endpoint::GenDiff, path, &mut sig.file, &[("x-need-rsync", "true".into())])?;
        if signature_probe_status(&response)? {
            let receipt = NativeReceipt::from_reply(&response)?;
            if number(&response, "x-version")? != versions.file
                || number(&response, "x-sync-content-version")? != versions.content
                || number(&response, "x-sync-target-file-len")? != size
                || number(&response, "x-fmtime")? != mtime
            {
                return Err("原厂签名节点核验期间远端版本改变".into());
            }
            let mut response = response;
            let body = crate::traffic::download(response.body_mut().with_config().limit(1024*1024).reader());
            if delta::verify_identity_delta(sig, body, size).map_err(io_error)? {
                versions.server_revision = receipt.revision;
            } else {
                return Err("原厂签名节点响应不能证明内容未变，请重新观察".into());
            }
        }
    }
    Ok(())
}

fn canonical_sequence(
    transport: &mut impl Transport,
    known: &mut std::collections::HashMap<String,CanonicalFingerprint>,
    native_server: bool,
    demand_mode: bool,
    path: &str,
    size: u64,
    sig: &mut delta::DiskSignature,
    versions: &mut Versions,
    mtime: u64,
) -> Result<String, String> {
    revision_sequence(transport, path, size, sig, versions, mtime, native_server)?;
    let needs_native = versions.server_revision.is_none() && native_server
        && !(demand_mode && size >= crate::sync::remote::PREVIEW_THRESHOLD);
    if !needs_native && demand_mode && size >= crate::sync::remote::PREVIEW_THRESHOLD && sig.block != 1024 {
        return Ok(format!("rsync-{}-{}", sig.block, sig.fingerprint));
    }
    if sig.block == 1024 && !needs_native {
        return Ok(sig.fingerprint.clone());
    }
    if let Some(previous) = known.get(path).filter(|_| !needs_native) {
        if previous.size == size && previous.server_signature == sig.fingerprint {
            return Ok(previous.canonical.clone());
        }
    }
    // The ledger uses the same 1024-byte blocks across NAS versions.
    let r = transport.stream(Endpoint::GenDiff, path, &mut signature_body(None)?, &[("x-need-rsync", "false".into())])?;
    if number(&r, "x-version")? != versions.file
        || number(&r, "x-sync-content-version")? != versions.content
    {
        return Err("签名读取期间远端版本改变".into());
    }
    let receipt = NativeReceipt::from_reply(&r)?;
    if receipt.revision.is_some() {
        if number(&r, "x-sync-target-file-len")? != size || number(&r, "x-fmtime")? != mtime {
            return Err("原厂节点版本对应的文件长度或时间改变".into());
        }
        if let (Some(expected), Some(observed)) = (versions.server_revision, receipt.revision) {
            if expected != observed { return Err("签名与回读的原厂节点版本不符".into()); }
        }
    }
    let mut file = scratch()?;
    full_body(r, size, &mut file)?;
    file.rewind().map_err(io_error)?;
    if delta::fingerprint_reader(&mut file, sig.block).map_err(io_error)? != sig.fingerprint {
        return Err("远端签名与内容不符".into());
    }
    file.rewind().map_err(io_error)?;
    let content_hash = super::upload_journal::hash_file(&mut file)?;
    if receipt.content_hash.as_ref().is_some_and(|hash| hash.as_str() != content_hash) {
        return Err("回读内容与原厂摘要回执不符".into());
    }
    let canonical = delta::fingerprint_reader(file, 1024).map_err(io_error)?;
    // Only the fully read and signature-verified body binds the current
    // native revision. An old upload receipt is never projected onto a
    // new legacy signature merely because its contents look identical.
    versions.server_revision = receipt.revision.or(versions.server_revision);
    known.insert(
        path.into(),
        CanonicalFingerprint {
            size,
            server_signature: sig.fingerprint.clone(),
            canonical: canonical.clone(),
            content_hash: Some(content_hash),
        },
    );
    Ok(canonical)
}

/// The stamp of an already listed file: signature, versions and the node
/// revision that vouches for it. Baseline knowledge stays with the owning
/// client, which `finish_stamp` applies afterwards.
fn stamp_sequence(
    transport: &mut impl Transport,
    caches: &mut SignatureCaches,
    native_server: bool,
    demand_mode: bool,
    path: &str,
    root: &str,
    meta: &super::RemoteFile,
) -> Result<RemoteEntry, String> {
    if meta.is_dir { return Err("签名目标不是普通文件".into()); }
    let size = meta.size;
    let (fingerprint, versions) = if size == 0 {
        // gensign(empty, empty) mutates mtime; gendiff is read-only.
        let sig = delta::signature(b"", 1024);
        let r = transport.send("POST", Endpoint::GenDiff, path, sig.clone(), &[("x-need-rsync", "false".into())], 4096)?;
        if r.status >= 400 && r.status != 409 {
            return Err(format!("读取远端空文件签名失败：HTTP {}", r.status));
        }
        if r.status != 409 || r.header("x-result") != Some("nodiff") || !r.body.is_empty() {
            return Err("远端空文件在扫描后改变".into());
        }
        let file = r.header("x-version").and_then(|v| v.parse().ok()).ok_or("空文件版本无效")?;
        let content = r.header("x-sync-content-version").and_then(|v| v.parse().ok()).ok_or("空文件内容版本无效")?;
        let generation = r.header("x-path-generation").unwrap_or("0").parse().map_err(|_| "空文件路径世代无效")?;
        (
            crate::sync::remote::digest(&sig),
            Versions {
                resume: Default::default(),
                server_revision: crate::sync::remote::ServerRevision::parse(r.header("x-sync-epoch"), r.header("x-sync-id"))?,
                file,
                content,
                generation,
            },
        )
    } else {
        let (mut sig, mut versions) =
            signature_sequence(transport, &mut caches.versions, path, size, size, meta.mtime, &mut signature_body(None)?)?;
        (
            canonical_sequence(transport, &mut caches.canonical, native_server, demand_mode, path, size, &mut sig, &mut versions, meta.mtime)?,
            versions,
        )
    };
    Ok(RemoteEntry {
        content_hash: None,
        server_revision: versions.server_revision,
        path: path[root.len() + 1..].into(),
        is_dir: false,
        directory_birth_time: None,
        size,
        mtime: meta.mtime,
        fingerprint,
        version: versions.file,
        content_version: versions.content,
        generation: versions.generation,
    })
}

impl SyncClient {
    fn native_server(&self) -> bool {
        self.server.version.is_some_and(|version| version >= [0, 20, 16])
    }
    /// Baseline knowledge of the owning client completes a stamp.
    pub(super) fn finish_stamp(&self, path: &str, entry: &mut RemoteEntry,
        canonical: &std::collections::HashMap<String, CanonicalFingerprint>) -> Result<(), String> {
        self.enrich_content(path, entry);
        if entry.content_hash.is_none() {
            if let Some(hash) = canonical.get(path).filter(|cached| cached.size == entry.size && cached.canonical == entry.fingerprint)
                .and_then(|cached| cached.content_hash.as_deref()) {
                entry.content_hash = Some(crate::sync::remote::ContentHash::parse(hash)?);
            }
        }
        Ok(())
    }
    pub(super) fn signature_from_nas(
        &mut self,
        path: &str,
        remote_size: u64,
        probe_size: u64,
        mtime: u64,
        basis: &mut File,
    ) -> Result<(delta::DiskSignature, Versions), String> {
        let mut known = std::mem::take(&mut self.versions);
        let result = signature_sequence(self, &mut known, path, remote_size, probe_size, mtime, basis);
        self.versions = known;
        result
    }

    /// Bind a native node revision to the observed signature without reading
    /// the whole file or borrowing a revision from an earlier upload receipt.
    pub(super) fn verify_signature_revision(
        &mut self,
        path: &str,
        size: u64,
        sig: &mut delta::DiskSignature,
        versions: &mut Versions,
        mtime: u64,
    ) -> Result<(), String> {
        revision_sequence(self, path, size, sig, versions, mtime, self.native_server())
    }

    pub(super) fn canonical_fingerprint(
        &mut self,
        path: &str,
        size: u64,
        sig: &mut delta::DiskSignature,
        versions: &mut Versions,
        mtime: u64,
    ) -> Result<String, String> {
        let mut known = std::mem::take(&mut self.canonical);
        let native_server = self.native_server();
        let demand_mode = self.demand_mode;
        let result = canonical_sequence(self, &mut known, native_server, demand_mode, path, size, sig, versions, mtime);
        self.canonical = known;
        result
    }
}

impl SyncClient {
    pub fn file_stamp(&mut self, path: &str, size: u64) -> Result<RemoteEntry, String> {
        let meta = self.listed_file(path)?;
        if meta.size != size {
            return Err("远端文件在扫描后改变大小".into());
        }
        self.file_stamp_listed(path, &meta)
    }

    /// Only the startup directory observer may supply already listed metadata.
    /// Its caller verifies the entire directory again before publishing stamps.
    pub(crate) fn file_stamp_listed(&mut self, path: &str, meta: &super::RemoteFile) -> Result<RemoteEntry, String> {
        self.user_path(path)?;
        let (root, native_server, demand_mode) = (self.root.clone(), self.native_server(), self.demand_mode);
        let mut caches = SignatureCaches { versions: std::mem::take(&mut self.versions), canonical: std::mem::take(&mut self.canonical) };
        let stamped = stamp_sequence(self, &mut caches, native_server, demand_mode, path, &root, meta);
        self.versions = caches.versions;
        let canonical = caches.canonical;
        let mut entry = match stamped {
            Ok(entry) => entry,
            Err(error) => { self.canonical = canonical; return Err(error); }
        };
        let finished = self.finish_stamp(path, &mut entry, &canonical);
        self.canonical = canonical;
        finished.map(|()| entry)
    }

}

impl RequestScope {
    /// The stamp of an already listed file, sent on this scope alone.
    pub(super) fn stamp_listed(&self, path: &str, meta: &super::RemoteFile, caches: &mut SignatureCaches) -> Result<RemoteEntry, String> {
        self.user_path(path)?;
        let mut transport = self.clone();
        stamp_sequence(&mut transport, caches, self.native_server, self.demand_mode, path, &self.root, meta)
    }
}

impl SyncClient {

    pub fn download_to(
        &mut self,
        path: &str,
        basis: Option<&Path>,
        destination: &Path,
    ) -> Result<TransferStats, String> {
        let file = self.listed_file(path)?;
        let before = self.file_stamp(path, file.size)?;
        let mut basis = basis.map(File::open).transpose().map_err(io_error)?;
        let mut sig = signature_body(basis.as_mut())?;
        let r = self.post_file(
            Endpoint::GenDiff,
            path,
            &mut sig,
            &[("x-need-rsync", basis.is_some().to_string())],
        )?;
        let dir = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut output = tempfile::NamedTempFile::new_in(dir).map_err(io_error)?;
        let delta = r.status().as_u16() == 200;
        let wire_bytes = if delta {
            crate::traffic::download_phase("downloading");
            delta::apply_to(
                basis.as_mut().ok_or("服务端返回了没有basis的delta")?,
                crate::traffic::download_payload(r.into_body().into_reader()),
                crate::traffic::download_output(output.as_file_mut()),
                file.size,
            )
            .map_err(io_error)?
        } else {
            download_body(
                r,
                file.size,
                &mut crate::traffic::download_output(output.as_file_mut()),
            )?;
            file.size
        };
        crate::traffic::download_phase("verifying");
        if !crate::sync::runner::matches_entry(output.path(), &before)? {
            return Err("下载内容与远端签名不符".into());
        }
        if self.file_stamp(path, file.size)? != before {
            return Err("下载期间远端版本改变".into());
        }
        crate::sync::runner::restore_mtime(output.path(), before.mtime)?;
        let hash = crate::sync::remote::ContentHash::from_reader(File::open(output.path()).map_err(io_error)?)?;
        self.remember_content(path, &before, hash)?;
        output.as_file().sync_all().map_err(io_error)?;
        output
            .persist(destination)
            .map_err(|e| e.error.to_string())?;
        Ok(TransferStats { wire_bytes, delta })
    }

    pub fn upload_from(
        &mut self,
        path: &str,
        source: &Path,
        mtime: u64,
        expected: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        self.user_path(path)?;
        let policy = self.name_policy_snapshot();
        self.check_names_at(path, policy)?;
        self.with_publication_lock(path, |client| {
            client.upload_locked(path, source, mtime, expected, policy)
        })
    }

    pub(super) fn verified_native_base(&mut self, path: &str, expected: &RemoteEntry) -> Result<super::upload_journal::NativeBase, String> {
        if let Some(hash) = &expected.content_hash {
            return Ok(super::upload_journal::NativeBase { entry: expected.clone(), hash: hash.as_str().into() });
        }
        if let Some(hash) = self.canonical.get(path).filter(|cached| cached.size == expected.size && cached.canonical == expected.fingerprint)
            .and_then(|cached| cached.content_hash.clone()) {
            return Ok(super::upload_journal::NativeBase { entry: expected.clone(), hash });
        }
        let response = self.post_file(Endpoint::GenDiff, path, &mut signature_body(None)?, &[("x-need-rsync", "false".into())])?;
        if number(&response, "x-version")? != expected.version || number(&response, "x-sync-content-version")? != expected.content_version {
            return Err("读取原厂基线摘要期间远端版本改变".into());
        }
        let mut file = scratch()?;
        full_body(response, expected.size, &mut file)?;
        file.rewind().map_err(io_error)?;
        if !expected.matches_reader(&mut file, None)? { return Err("原厂基线内容与已核验签名不符".into()); }
        let hash = super::upload_journal::hash_file(&mut file)?;
        if self.file_stamp(path, expected.size)? != *expected { return Err("读取原厂基线摘要后远端版本改变".into()); }
        self.remember_content(path, expected, crate::sync::remote::ContentHash::parse(&hash)?)?;
        Ok(super::upload_journal::NativeBase { entry: expected.clone(), hash })
    }

    fn native_upload_signature(&mut self, path: &str, basis: &mut File, base: &super::upload_journal::NativeBase,
        versions: &Versions, mtime: u64) -> Result<(delta::DiskSignature, super::resume::UploadResume), String> {
        let mut extras = base.headers();
        extras.extend([("x-sync-conflict-mode", "base-v1".into()), ("x-fmtime", mtime.to_string()), ("x-version", versions.file.to_string())]);
        let response = self.post_file(Endpoint::GenSign, path, basis, &extras)?;
        if response.status().as_u16() != 200 { return Err(format!("原厂上传签名预检失败：HTTP {}", response.status())); }
        if number(&response, "x-path-generation")? != versions.generation { return Err("原厂上传签名路径世代改变".into()); }
        // base-v1 intentionally omits the legacy version headers. Keep the
        // separately verified legacy Versions and consume only its native fields.
        let resume = super::resume::UploadResume::from_headers(header(&response, "x-offset"), header(&response, "x-diffmd5"), header(&response, "x-sync-guard"));
        if resume.guard.is_none() { return Err("原厂上传签名缺少提交保护值".into()); }
        let signature = delta::copy_signature(crate::traffic::download(response.into_body().into_reader()), scratch()?, base.entry.size).map_err(io_error)?;
        Ok((signature, resume))
    }

    fn upload_locked(
        &mut self,
        path: &str,
        source: &Path,
        mtime: u64,
        expected: Option<&RemoteEntry>,
        policy: crate::name_experiment::NamePolicySnapshot,
    ) -> Result<TransferStats, String> {
        let source_path = source;
        let mut original = File::open(source_path).map_err(io_error)?;
        let initial_metadata = original.metadata().map_err(io_error)?;
        if !initial_metadata.is_file() {
            return Err("上传源必须是普通文件".into());
        }
        let identity = source_identity(&initial_metadata);
        let (mut source, content_hash) = upload_snapshot(&mut original)?;
        verify_source_path(source_path, &identity, &content_hash)?;
        let length = size(&source)?;
        let fingerprint = delta::fingerprint_reader(&mut source, 1024).map_err(io_error)?;
        source.rewind().map_err(io_error)?;
        let mut patch = None;
        let mut native_base = None;
        let versions = if let Some(expected) = expected {
            if expected.is_dir {
                return Err("更新目标必须是普通文件".into());
            }
            if expected.size == length && expected.fingerprint == fingerprint {
                if self.file_stamp(path, expected.size)? != *expected {
                    return Err("远端内容已改变".into());
                }
                verify_source_path(source_path, &identity, &content_hash)?;
                self.admit_user_mutation(path, policy)?;
                if expected.mtime != mtime {
                    let mut signature = signature_body(Some(&mut source))?;
                    let response = self.post_file(Endpoint::GenSign,path,&mut signature,&[
                        ("x-version",expected.version.to_string()),("x-sync-base-version",expected.content_version.to_string()),
                        ("x-path-generation",expected.generation.to_string()),("x-fmtime",mtime.to_string())])?;
                    if response.status().as_u16() != 200 || header(&response,"x-result") != Some("nochange") {
                        return Err(format!("相同内容时间更新未确认：HTTP {}",response.status()));
                    }
                    let mut response=response;
                    if !response.body_mut().with_config().limit(4096).read_to_vec().map_err(|error|error.to_string())?.is_empty() {
                        return Err("相同内容时间更新响应不是空正文".into());
                    }
                    self.versions.remove(path);
                    let saved=self.file_stamp(path,length)?;
                    if saved.mtime != mtime || !expected.same_file_content(&saved) || saved.generation != expected.generation {
                        return Err("相同内容时间更新后的远端状态不符".into());
                    }
                    verify_source_path(source_path, &identity, &content_hash)?;
                    self.remember_content(path,&saved,crate::sync::remote::ContentHash::parse(&content_hash)?)?;
                }
                return Ok(TransferStats {
                    wire_bytes: 0,
                    delta: true,
                });
            }
            let probe = length.max(expected.size).max(1);
            let mut basis = signature_body((expected.size == 0).then_some(&mut source))?;
            let (mut sig, mut versions) =
                self.signature_from_nas(path, expected.size, probe, mtime, &mut basis)?;
            if versions.file != expected.version
                || versions.content != expected.content_version
                || versions.generation != expected.generation
                || self.canonical_fingerprint(path, expected.size, &mut sig, &mut versions, expected.mtime)?
                    != expected.fingerprint
            {
                return Err("远端内容已改变，保留本地内容并重新合并".into());
            }
            if expected.server_revision.is_some() {
                let base = self.verified_native_base(path, expected)?;
                let (native_sig, resume) = self.native_upload_signature(path, &mut basis, &base, &versions, mtime)?;
                if native_sig.block != sig.block || native_sig.fingerprint != sig.fingerprint {
                    return Err("原厂提交保护对应的远端内容已改变".into());
                }
                sig = native_sig;
                versions.resume = resume;
                native_base = Some(base);
            }
            if length > 0 && expected.size > 0 {
                let mut file = scratch()?;
                source.rewind().map_err(io_error)?;
                if delta::diff_to(&mut sig, &mut source, &mut file)? && size(&file)? < length {
                    patch = Some(file);
                }
            }
            if self.file_stamp(path, expected.size)? != *expected {
                return Err("提交前远端版本改变".into());
            }
            versions
        } else {
            let (parent, name) = path.rsplit_once('/').ok_or("文件路径无效")?;
            require_new(&self.list_at(parent)?, name)?;
            let decision = self.request(
                Endpoint::Upload,
                "GET",
                path,
                vec![],
                &[("x-filesize", length.to_string())],
                4096,
            )?;
            Versions {
                resume: super::resume::UploadResume::from_headers(decision.header("x-offset"), decision.header("x-diffmd5"), decision.header("x-sync-guard")),
                server_revision: None,
                file: 0,
                content: 0,
                generation: upload_generation(&decision)?,
            }
        };
        let delta = patch.is_some();
        let native = native_base.is_some() || (expected.is_none() && self.server.version.is_some_and(|version| version >= [0, 20, 16]));
        let body = patch.as_mut().unwrap_or(&mut source);
        let body_size = size(body)?;
        let entity = super::upload_journal::UploadEntity {
            identity: self.transfer_identity(), path: path.into(), connid: self.connid, ops: self.ops,
            mtime, delta, size: body_size, hash: super::upload_journal::hash_file(body)?, content_hash: content_hash.clone(),
            expected: expected.cloned(), base: native_base.clone(),
        };
        let journal = super::upload_journal::UploadJournal::for_entity(&entity)?;
        let offset = journal.prepare(&entity, &versions.resume, body)?;
        let wire_bytes = body_size - offset;
        crate::traffic::checkpoint().map_err(io_error)?;
        let mut extras = vec![
            ("x-version", versions.file.to_string()),
            ("x-sync-base-version", versions.content.to_string()),
            ("x-offset", offset.to_string()),
            ("x-fmtime", mtime.to_string()),
            ("x-file-ct", "0".into()),
            ("x-path-generation", versions.generation.to_string()),
            ("x-need-rsync", delta.to_string()),
        ];
        if native {
            extras.extend([("x-sync-conflict-mode", "base-v1".into()), ("x-sync-content-hash", content_hash.clone()), ("x-sync-target-file-len", length.to_string())]);
        }
        if let Some(base) = &native_base { extras.extend(base.headers()); }
        else if let Some(revision) = expected.and_then(|entry| entry.server_revision) { extras.extend(revision.base_headers()); }
        if offset > 0 {
            extras.push(("x-checksum", versions.resume.checksum.as_ref().ok_or("上传续传缺少校验和")?.to_ascii_lowercase()));
        }
        if let Some(guard) = &versions.resume.guard { extras.push(("x-sync-guard", guard.clone())); }
        verify_source_path(source_path, &identity, &content_hash)?;
        self.admit_user_mutation(path, policy)?;
        let complete = std::cell::Cell::new(crate::proto::http::SendEvidence::NotSent);
        let response = self.post_upload(path, body, wire_bytes, &extras, &complete, offset);
        crate::traffic::upload_phase("verifying");
        let evidence = complete.get();
        // Bind the lock decision to what the transport actually delivered: only
        // provably unsent attempts or explicit rejections/partial replies release.
        self.publication_uncertain = matches!(evidence, crate::proto::http::SendEvidence::Unknown | crate::proto::http::SendEvidence::Response);
        let mut invalid_receipt = false;
        let mut persist_failed = false;
        let acknowledgement = response.and_then(|mut r| {
            let status = r.status().as_u16();
            if status != 200 {
                if status == 206 {
                    // Persist resume eligibility before clearing the uncertainty
                    // flag: if this write fails the partial commit stays locked.
                    if let Err(error) = journal.acknowledge_partial(&entity) {
                        persist_failed = true;
                        return Err(error);
                    }
                    self.publication_uncertain = false;
                } else if (400..500).contains(&status) {
                    // An explicit 4xx rejection (including a repeated 401 after
                    // renewal) is known not to have published.
                    self.publication_uncertain = false;
                } else {
                    // 5xx after a full body may still have committed: keep checking.
                    self.publication_uncertain = true;
                }
                return Err(format!("上传提交失败：HTTP {status}"));
            }
            let receipt = NativeReceipt::from_reply(&r).and_then(|receipt| {
                if receipt.content_hash.as_ref().is_some_and(|hash| hash.as_str() != content_hash) {
                    return Err("上传回执内容摘要与提交快照不符".into());
                }
                Ok(receipt)
            }).map_err(|error| { invalid_receipt = true; error })?;
            r.body_mut().with_config().limit(4096).read_to_vec().map_err(|e| e.to_string())?;
            Ok(receipt)
        });
        // NotSent returns the transport's original error and releases the lock;
        // Incomplete is a fixed-length body cut short with no earlier unknown
        // submission: keep the resume journal and release without a POST replay.
        if matches!(evidence, crate::proto::http::SendEvidence::NotSent) {
            self.publication_uncertain = false;
            return acknowledgement.map(|_| TransferStats { wire_bytes, delta });
        }
        if persist_failed {
            // The NAS already confirmed a partial commit, but its resume
            // record could not be persisted: keep the lock and the journal.
            return acknowledgement.map(|_| TransferStats { wire_bytes, delta });
        }
        if !self.publication_uncertain {
            return acknowledgement.map(|_| TransferStats { wire_bytes, delta });
        }
        // Pause, a lost reply (Unknown) or a response whose outcome still needs
        // confirmation must never replay POST. Re-read the revision while still
        // holding exclusion for this path.
        let verification = crate::traffic::finish_cleanup(|| -> Result<Option<RemoteEntry>, String> {
            let saved = self.file_stamp(path, length)?;
            source.rewind().map_err(io_error)?;
            Ok(saved.matches_reader(&mut source, Some(&fingerprint))?.then_some(saved))
        });
        let saved = match verification {
            Ok(Some(saved)) => saved,
            Ok(None) => return Err("上传后签名核验失败".into()),
            Err(error) => return Err(acknowledgement.err().unwrap_or(error)),
        };
        // Content read-back alone cannot validate a contradictory receipt or a
        // different node revision: keep the lock and recovery record.
        if invalid_receipt { return Err(acknowledgement.err().unwrap_or("上传回执无效".into())); }
        if let Ok(receipt) = &acknowledgement {
            if let (Some(ack), Some(observed)) = (receipt.revision, saved.server_revision) {
                if ack != observed { return Err("上传后节点版本与提交回执不符，保留恢复记录".into()); }
            }
        }
        self.publication_uncertain = false;
        verify_source_path(source_path, &identity, &content_hash).map_err(|_| "上传期间本地源改变，远端已核验为提交快照；保留本地内容重试".to_owned())?;
        self.remember_content(path, &saved, crate::sync::remote::ContentHash::parse(&content_hash)?)?;
        journal.clear()?;
        Ok(TransferStats { wire_bytes, delta })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, SeekFrom};
    use std::net::TcpListener;
    use std::time::Duration;

    #[test]
    fn source_replacement_with_identical_bytes_is_detected_by_inode() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let replacement = dir.path().join("replacement");
        std::fs::write(&source, b"same bytes").unwrap();
        let opened = File::open(&source).unwrap();
        let identity = source_identity(&opened.metadata().unwrap());
        std::fs::write(&replacement, b"same bytes").unwrap();
        std::fs::rename(&replacement, &source).unwrap();
        let hash = super::super::upload_journal::hash_file(&mut File::open(&source).unwrap()).unwrap();
        assert!(verify_source_path(&source, &identity, &hash).unwrap_err().contains("对象已替换"));
    }

    #[test]
    fn native_signature_probe_rejects_errors_and_ambiguous_results() {
        for (status, result, accepted) in [(200,None,true),(409,Some("nodiff"),true),(409,None,false),(500,None,false),(503,None,false),(403,None,false)] {
            let mut reply = ureq::http::Response::builder().status(status);
            if let Some(result) = result { reply = reply.header("x-result",result); }
            let reply = reply.body(ureq::Body::builder().data(b"")).unwrap();
            assert_eq!(signature_probe_status(&reply).is_ok(),accepted,"unexpected status {status} accepted");
        }
        let reply = ureq::http::Response::builder().status(409).header("x-result","nodiff").header("x-result","other")
            .body(ureq::Body::builder().data(b"")).unwrap();
        assert!(signature_probe_status(&reply).is_err());
    }

    #[test]
    fn alignment_native_receipt_rejects_nontext_or_duplicate_content_evidence() {
        let invalid=ureq::http::Response::builder().status(200)
            .header("x-sync-content-hash",ureq::http::HeaderValue::from_bytes(&[0xff]).unwrap())
            .body(ureq::Body::builder().data(b"")).unwrap();
        assert!(NativeReceipt::from_reply(&invalid).is_err(),"non-text content evidence was silently ignored");
        let duplicate=ureq::http::Response::builder().status(200)
            .header("x-sync-content-hash","0".repeat(64)).header("x-sync-content-hash","1".repeat(64))
            .body(ureq::Body::builder().data(b"")).unwrap();
        assert!(NativeReceipt::from_reply(&duplicate).is_err());
    }

    #[test]
    fn alignment_native_receipt_preserves_unsigned_revision_and_legacy_absence() {
        let reply=ureq::http::Response::builder().status(200)
            .header("x-sync-content-hash","6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85")
            .header("x-sync-epoch","18446744073709551615").header("x-sync-id","7")
            .body(ureq::Body::builder().data(b"")).unwrap();
        let receipt=NativeReceipt::from_reply(&reply).unwrap();
        assert_eq!(receipt.revision,Some(crate::sync::remote::ServerRevision { epoch:u64::MAX,sync_id:7 }));
        assert_eq!(receipt.content_hash.unwrap().as_str(),blake3::hash(b"abc").to_hex().as_str());
        let legacy=ureq::http::Response::builder().status(200).body(ureq::Body::builder().data(b"")).unwrap();
        let receipt=NativeReceipt::from_reply(&legacy).unwrap(); assert!(receipt.revision.is_none() && receipt.content_hash.is_none());
    }

    #[test]
    fn alignment_native_read_rejects_duplicate_version_evidence() {
        let reply = ureq::http::Response::builder().status(409)
            .header("x-version", "1").header("x-version", "9")
            .header("x-sync-content-version", "2").header("x-path-generation", "0")
            .header("x-sync-epoch", "11213646435533340981").header("x-sync-id", "1")
            .body(ureq::Body::builder().data(b"native receipt before")).unwrap();
        assert!(Versions::from_reply(&reply).is_err(), "ambiguous legacy version bound a native receipt");
    }

    #[test]
    fn alignment_native_read_rejects_duplicate_unsigned_revision_evidence() {
        let reply = ureq::http::Response::builder().status(409)
            .header("x-version", "1").header("x-sync-content-version", "2").header("x-path-generation", "0")
            .header("x-sync-epoch", "11213646435533340981").header("x-sync-epoch", "7").header("x-sync-id", "1")
            .body(ureq::Body::builder().data(b"native receipt before")).unwrap();
        assert!(Versions::from_reply(&reply).is_err(), "ambiguous epoch was accepted as a native revision");
    }

    #[test]
    fn upload_source_snapshot_cannot_change_after_preflight() {
        let mut source = tempfile::tempfile().unwrap(); source.write_all(b"abc").unwrap();
        let (mut snapshot, hash) = upload_snapshot(&mut source).unwrap();
        source.rewind().unwrap(); source.write_all(b"xyz").unwrap();
        snapshot.rewind().unwrap(); let mut sent = Vec::new(); snapshot.read_to_end(&mut sent).unwrap();
        assert_eq!(sent, b"abc");
        assert_eq!(hash, "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85");
    }

    #[test]
    fn progress_full_body_counts_only_payload_and_enters_verification_after_eof() {
        let bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let phases = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let count = bytes.clone();
        let seen = phases.clone();
        crate::traffic::download_metrics(
            std::sync::Arc::new(move |n| {
                count.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            }),
            std::sync::Arc::new(move |phase| seen.lock().unwrap().push(phase)),
            || {
                let reply = ureq::http::Response::builder()
                    .status(409)
                    .header("x-result", "nodiff")
                    .body(ureq::Body::builder().data(b"abc"))
                    .unwrap();
                download_body(reply, 3, &mut Vec::new()).unwrap();
            },
        );
        assert_eq!(bytes.load(std::sync::atomic::Ordering::Relaxed), 3);
        assert_eq!(*phases.lock().unwrap(), ["downloading", "verifying"]);
    }

    #[test]
    fn progress_metadata_body_never_counts_payload_or_advances_download_phase() {
        let bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let phases = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let count = bytes.clone();
        let seen = phases.clone();
        crate::traffic::download_metrics(
            std::sync::Arc::new(move |n| {
                count.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            }),
            std::sync::Arc::new(move |phase| seen.lock().unwrap().push(phase)),
            || {
                let reply = ureq::http::Response::builder()
                    .status(409)
                    .header("x-result", "nodiff")
                    .body(ureq::Body::builder().data(b"abc"))
                    .unwrap();
                // The signature-normalization fallback reads content, but is metadata work.
                full_body(reply, 3, &mut Vec::new()).unwrap();
            },
        );
        assert_eq!(bytes.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(phases.lock().unwrap().is_empty());
    }

    #[test]
    fn canonical_body_test_observer_preserves_metadata_metrics() {
        let response = ureq::http::Response::builder().status(409).header("x-result", "nodiff")
            .body(ureq::Body::builder().data(b"abc")).unwrap();
        let bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let count = bytes.clone();
        let before = canonical_body_bytes();
        let mut output = tempfile::tempfile().unwrap();
        crate::traffic::download_metrics(std::sync::Arc::new(move |n| { count.fetch_add(n, std::sync::atomic::Ordering::Relaxed); }),
            std::sync::Arc::new(|_| {}), || full_body(response, 3, &mut output)).unwrap();
        assert_eq!(canonical_body_bytes()-before, 3);
        assert_eq!(bytes.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    fn nodiff_requires_status_result_and_an_exact_body_length() {
        fn download(status: u16, nodiff: bool, data: &[u8], size: u64) -> Result<Vec<u8>, String> {
            let mut reply = ureq::http::Response::builder().status(status);
            if nodiff {
                reply = reply.header("x-result", "nodiff");
            }
            let response = reply.body(ureq::Body::builder().data(data)).unwrap();
            let mut output = tempfile::tempfile().unwrap();
            full_body(response, size, &mut output)?;
            output.rewind().unwrap();
            let mut bytes = Vec::new();
            output.read_to_end(&mut bytes).unwrap();
            Ok(bytes)
        }
        assert_eq!(download(409, true, b"abc", 3).unwrap(), b"abc");
        assert!(download(409, true, b"", 0).unwrap().is_empty());
        assert!(download(409, false, b"abc", 3).is_err());
        assert!(download(494, false, b"no ecdh context", 15).is_err());
        assert!(download(409, true, b"ab", 3).is_err());
        assert!(download(409, true, b"abcd", 3).is_err());
    }



    /// Loopback NAS for the publication lock: control channel, event channel and
    /// the HTTP endpoints `upload_from` touches. `verify` counts every signature
    /// read of the target, `release` every lock delete, `posts` every genapply.
    struct A02Fixture {
        rejected_once: std::sync::atomic::AtomicBool,
        fail_verify_flag: std::sync::atomic::AtomicBool,
        folders: std::sync::Mutex<std::collections::BTreeSet<String>>,
        committed: std::sync::Arc<std::sync::atomic::AtomicBool>,
        mode: std::sync::Arc<std::sync::Mutex<A02Mode>>,
        log: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        verify: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        release: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        posts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        watches: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }
    #[derive(Clone)]
    enum A02Mode {
        /// Commit the body, then close without a reply.
        LoseReply,
        /// Commit the body and reply with the given status/headers.
        Reply { status: u16, headers: Vec<(String, String)>, commit: bool },
        /// Reject with 401 on the first attempt, then behave like Reply.
        Reject401Then(A02Reply),
    }
    #[derive(Clone, Debug)]
    struct A02Reply {
        status: u16,
        headers: Vec<(String, String)>,
        commit: bool,
    }
    impl A02Fixture {
        fn fail_verify(&self) -> bool { self.fail_verify_flag.load(std::sync::atomic::Ordering::SeqCst) }
        fn new(mode: A02Mode) -> std::sync::Arc<Self> {
            std::sync::Arc::new(Self {
                rejected_once: std::sync::atomic::AtomicBool::new(false),
                fail_verify_flag: std::sync::atomic::AtomicBool::new(false),
                folders: std::sync::Mutex::new(["vol1", "vol1/17", "vol1/17/share"].into_iter().map(str::to_owned).collect()),
                committed: Default::default(),
                mode: std::sync::Arc::new(std::sync::Mutex::new(mode)),
                log: Default::default(), verify: Default::default(), release: Default::default(),
                posts: Default::default(), watches: Default::default(), stop: Default::default(),
            })
        }
    }

    fn verify_phase(nas: &A02Fixture) -> bool {
        nas.log.lock().unwrap().iter().any(|entry| entry == "genapply")
    }

    fn a02_list(path: &str, root: &str, body: &[u8], nas: &A02Fixture) -> serde_json::Value {
        let key = path.trim_start_matches('/');
        let folders = nas.folders.lock().unwrap();
        let mut rows: Vec<serde_json::Value> = folders.iter().filter_map(|folder| {
            let (parent, name) = folder.rsplit_once('/')?;
            (parent == key).then(|| serde_json::json!({"name":name,"dir":1,"size":0,"mtim":1,"btim":1}))
        }).collect();
        if key == root.trim_start_matches('/') && nas.committed.load(std::sync::atomic::Ordering::SeqCst) {
            rows.push(serde_json::json!({"name":"payload.bin","dir":0,"size":body.len(),"mtim":1,"btim":1}));
        }
        serde_json::json!(rows)
    }

    fn serve_a02_nas(listener: TcpListener, root: &str, nas: std::sync::Arc<A02Fixture>, body: Vec<u8>) -> std::thread::JoinHandle<()> {
        use crate::proto::fnos_ws::b64_encode;
        use crate::sync::client::reconnect_tests::{frame, send, sync_watch_pull};
        use std::sync::atomic::Ordering;
        let root = std::sync::Arc::new(root.to_owned());
        std::thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            let mut controls = Vec::new();
            let mut events = Vec::new();
            while !nas.stop.load(Ordering::Relaxed) {
                let Ok((mut socket, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                };
                socket.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
                let mut peek = [0u8; 64];
                let n = socket.peek(&mut peek).unwrap_or(0);
                let head = String::from_utf8_lossy(&peek[..n]).to_string();
                if head.starts_with("GET /websocket?type=main") {
                    let shared_root = root.clone();
                    let shared_body = body.clone();
                    let shared_nas = nas.clone();
                    socket.set_nonblocking(false).unwrap();
                    socket.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
                    controls.push(std::thread::spawn(move || {
                        let mut key = String::new();
                        {
                            let mut reader = BufReader::new(&mut socket);
                            loop {
                                let mut line = String::new();
                                match reader.read_line(&mut line) {
                                    Ok(0) => return,
                                    Ok(_) if line == "\r\n" => break,
                                    Ok(_) => if let Some(v) = line.strip_prefix("Sec-WebSocket-Key: ") { key = v.trim().to_owned(); },
                                    Err(_) => return,
                                }
                            }
                        }
                        socket.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
                        write!(socket, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
                            crate::proto::ws::accept_key(&key)).unwrap();
                        send(&mut socket, 1, serde_json::json!({"result":"succ","uid":17,"machineId":"nas","user":"fixture","token":"fixture","secret":b64_encode(&[1;16])}).to_string().as_bytes());
                        loop {
                            if shared_nas.stop.load(Ordering::Relaxed) { break; }
                            let (opcode, bytes) = match frame(&mut socket) {
                                Ok(v) => v,
                                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => continue,
                                Err(_) => break,
                            };
                            if opcode == 8 { break; }
                            if opcode != 1 { continue; }
                            let text = String::from_utf8(bytes).unwrap();
                            let request: serde_json::Value = if let Ok(unsigned) = serde_json::from_str(&text) {
                                unsigned
                            } else {
                                serde_json::from_str(&text[44..]).unwrap()
                            };
                            if request["req"] == "user.login" { continue; }
                            let path = request["path"].as_str().unwrap_or("").to_owned();
                            let req = request["req"].as_str().unwrap_or("").to_owned();
                            let key = path.trim_start_matches('/').to_owned();
                            let (files, errno) = match req.as_str() {
                                "file.lsDir" => (Some(serde_json::json!([{"name":"share","v":1,"uid":17}])), None),
                                "file.mkdir" => {
                                    let mut folders = shared_nas.folders.lock().unwrap();
                                    let inserted = folders.insert(key);
                                    (None, Some(if inserted { 0 } else { 1 }))
                                }
                                "file.ls" => (Some(a02_list(&key, &shared_root, &shared_body, &shared_nas)), None),
                                other => panic!("unexpected control request {other}"),
                            };
                            let mut value = serde_json::json!({"reqid": request["reqid"], "result":"succ"});
                            if let Some(files) = files { value["files"] = files; }
                            if let Some(errno) = errno { value["errno"] = serde_json::json!(errno); }
                            send(&mut socket, 1, value.to_string().as_bytes());
                        }
                    }));
                    continue;
                }
                if head.starts_with("GET /sync/event/register") {
                    nas.watches.fetch_add(1, Ordering::SeqCst);
                    socket.set_nonblocking(false).unwrap();
                    socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                    let ctx = sync_watch_pull(&mut socket);
                    socket.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
                    events.push((socket, ctx));
                    continue;
                }
                socket.set_nonblocking(false).unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut raw = Vec::new();
                let mut closed_early = false;
                while !raw.ends_with(b"\r\n\r\n") {
                    let mut b = [0];
                    match socket.read_exact(&mut b) {
                        Ok(()) => raw.push(b[0]),
                        Err(_) => { closed_early = true; break; }
                    }
                }
                if closed_early { continue; }
                let text = String::from_utf8_lossy(&raw).to_string();
                let line = text.lines().next().unwrap_or("").to_owned();
                let endpoint = line.split_ascii_whitespace().nth(1).unwrap_or("/").to_owned();
                let header = |name: &str| text.lines().find_map(|l| l.split_once(':')
                    .filter(|(k,_)| k.eq_ignore_ascii_case(name)).map(|(_,v)| v.trim().to_owned())).unwrap_or_default();
                let length: usize = header("content-length").parse().unwrap_or(0);
                let mut payload = vec![0; length];
                if header("expect").eq_ignore_ascii_case("100-continue") {
                    socket.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
                }
                socket.read_exact(&mut payload).unwrap_or(());
                match endpoint.as_str() {
                    "/sync/upload" => {
                        let rsync = header("x-filesize") != body.len().to_string() || nas.committed.load(Ordering::SeqCst);
                        let extra = if rsync { "x-need-rsync: true\r\n" } else { "x-need-rsync: false\r\n" };
                        write!(socket, "HTTP/1.1 200 OK\r\n{extra}x-path-generation: 12\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    }
                    "/sync/genapply" => {
                        nas.posts.fetch_add(1, Ordering::SeqCst);
                        nas.log.lock().unwrap().push("genapply".into());
                        let mode = nas.mode.lock().unwrap().clone();
                        match mode {
                            A02Mode::LoseReply => {
                                nas.committed.store(true, Ordering::SeqCst);
                                // Close without sending a final response.
                            }
                            A02Mode::Reply { status, headers, commit } => {
                                if commit { nas.committed.store(true, Ordering::SeqCst); }
                                let extra: String = headers.iter().map(|(k,v)| format!("{k}: {v}\r\n")).collect();
                                write!(socket, "HTTP/1.1 {status} Status\r\n{extra}Content-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                            }
                            A02Mode::Reject401Then(reply) => {
                                if nas.rejected_once.load(Ordering::SeqCst) {
                                    if reply.commit { nas.committed.store(true, Ordering::SeqCst); }
                                    let extra: String = reply.headers.iter().map(|(k,v)| format!("{k}: {v}\r\n")).collect();
                                    write!(socket, "HTTP/1.1 {} Status\r\n{extra}Content-Length: 0\r\nConnection: close\r\n\r\n", reply.status).unwrap();
                                } else {
                                    nas.rejected_once.store(true, Ordering::SeqCst);
                                    write!(socket, "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                                }
                            }
                        }
                    }
                    "/sync/delete" => {
                        nas.release.fetch_add(1, Ordering::SeqCst);
                        nas.log.lock().unwrap().push("release".into());
                        let target = header("x-file");
                        use crate::proto::fnos_ws::b64_decode;
                        let decoded = String::from_utf8(b64_decode(&target).unwrap_or_default()).unwrap_or_default().trim_start_matches('/').to_owned();
                        {
                            let mut folders = nas.folders.lock().unwrap();
                            folders.retain(|folder| folder != &decoded && !folder.starts_with(&format!("{decoded}/")));
                        }
                        write!(socket, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    }
                    "/sync/gendiff" => {
                        let is_verify = verify_phase(&nas);
                        if is_verify {
                            nas.verify.fetch_add(1, Ordering::SeqCst);
                            nas.log.lock().unwrap().push("verify".into());
                            if nas.fail_verify() {
                                write!(socket, "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                                continue;
                            }
                        }
                        if is_verify {
                            write!(socket, "HTTP/1.1 409 Conflict\r\nx-result: nodiff\r\nx-version: 7\r\nx-sync-content-version: 3\r\nx-path-generation: 12\r\nx-fmtime: 1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                            socket.write_all(&body).unwrap();
                        } else {
                            let signature = crate::sync::delta::signature(&body, 1024);
                            write!(socket, "HTTP/1.1 200 OK\r\nx-version: 7\r\nx-sync-content-version: 3\r\nx-path-generation: 12\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", signature.len()).unwrap();
                            socket.write_all(&signature).unwrap();
                        }
                    }
                    "/sync/gensign" => {
                        if verify_phase(&nas) {
                            nas.verify.fetch_add(1, Ordering::SeqCst);
                            nas.log.lock().unwrap().push("verify".into());
                            if nas.fail_verify() {
                                write!(socket, "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                                continue;
                            }
                        }
                        let signature = crate::sync::delta::signature(&body, 1024);
                        write!(socket, "HTTP/1.1 200 OK\r\nx-version: 7\r\nx-sync-content-version: 3\r\nx-path-generation: 12\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", signature.len()).unwrap();
                        socket.write_all(&signature).unwrap();
                    }
                    other => {
                        nas.log.lock().unwrap().push(format!("unexpected:{other}"));
                        write!(socket, "HTTP/1.1 500 Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    }
                }
            }
            drop(events);
            for control in controls { let _ = control.join(); }
        })
    }

    struct A02Run {
        result: Result<TransferStats, String>,
        nas: std::sync::Arc<A02Fixture>,
        journal_file: std::path::PathBuf,
        lock_dirs: Vec<String>,
        verify_order: Vec<usize>,
        release_order: Vec<usize>,
    }
    fn a02_run(content: &[u8], mode: A02Mode, fail_verify: bool) -> A02Run {
        a02_run_with_slot(content, mode, fail_verify, None)
    }

    fn a02_run_with_slot(content: &[u8], mode: A02Mode, fail_verify: bool,
        journal_slot: Option<std::sync::Arc<std::sync::Mutex<Option<std::path::PathBuf>>>>) -> A02Run {
        // Unique root per run so leftover journals/locks cannot collide.
        let tag = super::super::uuid().unwrap().replace('-', "");
        let root = format!("/vol1/17/share-{tag}");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = crate::proto::addr::Target {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
            https: false,
        };
        let nas = A02Fixture::new(mode);
        {
            let mut folders = nas.folders.lock().unwrap();
            folders.insert(root.trim_start_matches('/').to_owned());
        }
        nas.fail_verify_flag.store(fail_verify, std::sync::atomic::Ordering::SeqCst);
        let server = serve_a02_nas(listener, &root, nas.clone(), content.to_vec());
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("payload.bin");
        std::fs::write(&source, content).unwrap();
        let login = crate::sync::client::LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let mut client = SyncClient::connect(login, root.clone()).unwrap();
        let identity = client.transfer_identity();
        let target_path = format!("{root}/payload.bin");
        if let Some(slot) = &journal_slot {
            let hash = super::super::upload_journal::hash_file(&mut File::open(&source).unwrap()).unwrap();
            let entity = super::super::upload_journal::UploadEntity {
                identity: identity.clone(), path: target_path.clone(), connid: client.connid, ops: client.ops,
                mtime: 1, delta: false, size: content.len() as u64, hash: hash.clone(), content_hash: hash,
                expected: None, base: None,
            };
            *slot.lock().unwrap() = Some(super::super::upload_journal::UploadJournal::for_entity(&entity).unwrap().file);
        }
        let result = client.upload_from(&target_path, &source, 1, None);
        // Give any asynchronous release a brief window before stopping.
        std::thread::sleep(Duration::from_millis(150));
        let log = nas.log.lock().unwrap().clone();
        let verify_order = log.iter().enumerate().filter(|(_, e)| *e == "verify").map(|(i, _)| i).collect();
        let release_order = log.iter().enumerate().filter(|(_, e)| *e == "release").map(|(i, _)| i).collect();
        let folders = nas.folders.lock().unwrap();
        let lock_dirs = folders.iter().filter(|f| f.contains(".fnsync-publish-")).cloned().collect();
        drop(folders);
        // Locate the upload-resume journal for this entity (same key formula as UploadJournal::for_entity).
        let entity_probe = super::super::upload_journal::UploadEntity {
            identity, path: target_path, connid: client.connid, ops: client.ops,
            mtime: 1, delta: false, size: content.len() as u64,
            hash: super::super::upload_journal::hash_file(&mut File::open(&source).unwrap()).unwrap(),
            content_hash: super::super::upload_journal::hash_file(&mut File::open(&source).unwrap()).unwrap(),
            expected: None, base: None,
        };
        let journal_file = super::super::upload_journal::UploadJournal::for_entity(&entity_probe).unwrap().file;
        drop(client);
        nas.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        server.join().unwrap();
        A02Run { result, nas, journal_file, lock_dirs, verify_order, release_order }
    }

    #[test]
    fn fix026_a02_lost_reply_verifies_inside_lock_and_releases_once() {
        let content = b"committed upload body for a02";
        let run = a02_run(content, A02Mode::LoseReply, false);
        assert!(run.result.is_ok(), "verified commit must succeed: {:?}", run.result);
        assert_eq!(run.nas.posts.load(std::sync::atomic::Ordering::SeqCst), 1, "Unknown must never replay POST");
        assert_eq!(run.nas.verify.load(std::sync::atomic::Ordering::SeqCst), 1, "one locked verification");
        assert_eq!(run.nas.release.load(std::sync::atomic::Ordering::SeqCst), 1, "confirmed commit releases lock once");
        assert!(run.verify_order.first().unwrap() < run.release_order.first().unwrap(), "verify must happen before release");
        assert!(run.lock_dirs.is_empty(), "lock directory must be gone after release");
        assert!(!run.journal_file.exists(), "journal cleared after verified commit");
    }

    #[test]
    fn fix026_d03_local_source_changed_after_verified_commit_keeps_journal() {
        // D03/L-5: the NAS committed and the locked verification passed, but the
        // local file changed again before the journal could be cleared. The
        // upload must fail with a retry message, the journal must survive and
        // the committed remote snapshot must differ from the latest local bytes.
        let content = b"committed body before a late local edit";
        let tag = super::super::uuid().unwrap().replace('-', "");
        let root = format!("/vol1/17/share-{tag}");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = crate::proto::addr::Target {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
            https: false,
        };
        let nas = A02Fixture::new(A02Mode::LoseReply);
        {
            let mut folders = nas.folders.lock().unwrap();
            folders.insert(root.trim_start_matches('/').to_owned());
        }
        let server = serve_a02_nas(listener, &root, nas.clone(), content.to_vec());
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("payload.bin");
        std::fs::write(&source, content).unwrap();
        let login = crate::sync::client::LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let mut client = SyncClient::connect(login, root.clone()).unwrap();
        let identity = client.transfer_identity();
        let target_path = format!("{root}/payload.bin");
        let committed_hash = super::super::upload_journal::hash_file(&mut File::open(&source).unwrap()).unwrap();
        let watcher = {
            let nas = nas.clone();
            let source = source.clone();
            std::thread::spawn(move || {
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while std::time::Instant::now() < deadline {
                    if nas.posts.load(std::sync::atomic::Ordering::SeqCst) >= 1 {
                        std::fs::write(&source, b"local edit raced with verification").unwrap();
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
            })
        };
        let result = client.upload_from(&target_path, &source, 1, None);
        watcher.join().unwrap();
        std::thread::sleep(Duration::from_millis(150));
        let error = result.err().expect("a raced local edit must not report success");
        assert!(error.contains("保留本地内容重试") || error.contains("核验失败"), "unexpected error: {error}");
        let entity_probe = super::super::upload_journal::UploadEntity {
            identity, path: target_path, connid: client.connid, ops: client.ops,
            mtime: 1, delta: false, size: content.len() as u64,
            hash: committed_hash.clone(), content_hash: committed_hash,
            expected: None, base: None,
        };
        let journal_file = super::super::upload_journal::UploadJournal::for_entity(&entity_probe).unwrap().file;
        assert!(journal_file.exists(), "a raced edit must keep the committed journal for retry");
        let latest_local = std::fs::read(&source).unwrap();
        assert_ne!(latest_local.as_slice(), content, "the local edit must be visible");
        drop(client);
        nas.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        server.join().unwrap();
    }

    #[test]
    fn fix026_a02_lost_reply_and_failed_reread_retains_lock_and_journal() {
        let content = b"committed upload body whose receipt is lost and reread fails";
        let run = a02_run(content, A02Mode::LoseReply, true);
        assert!(run.result.is_err(), "unverified publication must not report success");
        assert_eq!(run.nas.posts.load(std::sync::atomic::Ordering::SeqCst), 1, "Unknown must never replay POST");
        assert_eq!(run.nas.verify.load(std::sync::atomic::Ordering::SeqCst), 1, "one verification attempt, no POST retry loop");
        assert_eq!(run.nas.release.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(run.journal_file.exists());
        let top_locks: Vec<_> = run.lock_dirs.iter().filter(|d| !d.contains("/owner-")).collect();
        assert_eq!(top_locks.len(), 1, "publication lock must remain on NAS: {:?}", run.lock_dirs);
        assert!(!run.lock_dirs.is_empty() && run.result.as_ref().err().unwrap().contains("保留提交锁"), "error must report unconfirmed publication: {:?}", run.result);
    }

    #[test]
    fn fix026_a02_not_sent_releases_lock_with_original_error() {
        use crate::traffic::UploadEvent;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = crate::proto::addr::Target {
            host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false,
        };
        let root = "/vol1/17/share";
        let nas = A02Fixture::new(A02Mode::LoseReply);
        let server = serve_a02_nas(listener, root, nas.clone(), b"never sent".to_vec());
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("payload.bin");
        std::fs::write(&source, b"never sent").unwrap();
        let cancel = std::sync::Arc::new(crate::traffic::Cancellation::default());
        crate::traffic::bind(cancel.clone());
        let login = crate::sync::client::LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let mut client = SyncClient::connect(login, root.into()).unwrap();
        // Pause inside upload_start: after upload_locked's last pre-POST checkpoint,
        // right before post_file_at_tracked's own checkpoint. No request reaches the NAS.
        let pause_flag = cancel.clone();
        let result = crate::traffic::upload_metrics(
            std::sync::Arc::new(move |event| {
                if let UploadEvent::Start(_) = event { pause_flag.pause(); }
            }),
            || client.upload_from(&format!("{root}/payload.bin"), &source, 1, None),
        );
        cancel.resume();
        crate::traffic::bind(std::sync::Arc::new(crate::traffic::Cancellation::default()));
        drop(client);
        nas.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        server.join().unwrap();
        assert!(result.is_err());
        assert_eq!(nas.posts.load(std::sync::atomic::Ordering::SeqCst), 0, "NotSent must not reach the network");
        assert_eq!(nas.release.load(std::sync::atomic::Ordering::SeqCst), 1, "NotSent releases the publication lock once");
        assert_eq!(nas.verify.load(std::sync::atomic::Ordering::SeqCst), 0, "NotSent does not run post-commit verification");
        let err = result.unwrap_err();
        assert!(!crate::sync::client::unconfirmed_publication(&err), "NotSent must keep the original error: {err}");
    }

    #[test]
    fn fix026_a02_invalid_receipt_keeps_lock_even_when_reread_matches() {
        let content = b"body whose 200 reply carries a mismatched content hash";
        let headers = vec![("x-sync-content-hash".into(), "0".repeat(64))];
        let run = a02_run(content, A02Mode::Reply { status: 200, headers, commit: true }, false);
        assert!(run.result.is_err(), "mismatched receipt hash must not report success");
        assert_eq!(run.nas.posts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(run.nas.release.load(std::sync::atomic::Ordering::SeqCst), 0, "invalid receipt must not release the publication lock");
        assert!(run.journal_file.exists(), "journal must remain for an invalid receipt");
        assert!(run.lock_dirs.iter().any(|d| !d.contains("/owner-")), "NAS lock directory must remain");
    }

    #[test]
    fn fix026_a02_partial_reply_persist_failure_keeps_lock() {
        let content: &[u8] = b"body receiving 206 partial reply whose journal write fails";
        // prepare() saves once; make the following acknowledge_partial() save fail.
        super::super::upload_journal::fail_save_after(1);
        let run = a02_run(content, A02Mode::Reply { status: 206, headers: vec![], commit: false }, false);
        super::super::upload_journal::reset_save_fault();
        assert!(run.result.is_err());
        assert_eq!(run.nas.release.load(std::sync::atomic::Ordering::SeqCst), 0,
            "206 partial commit whose resume record failed to persist must keep the lock");
        assert!(run.lock_dirs.iter().any(|d| !d.contains("/owner-")), "lock directory must stay on NAS: {:?}", run.lock_dirs);
    }

    #[test]
    fn fix026_a02_401_then_success_renews_once_and_releases_once() {
        let content = b"upload after single 401 renewal";
        let reply = A02Reply {
            status: 200,
            headers: vec![],
            commit: true,
        };
        let run = a02_run(content, A02Mode::Reject401Then(reply), false);
        assert!(run.result.is_ok(), "retry after 401 must succeed: {:?}", run.result);
        assert_eq!(run.nas.posts.load(std::sync::atomic::Ordering::SeqCst), 2, "one 401 then exactly one retry POST");
        assert_eq!(run.nas.release.load(std::sync::atomic::Ordering::SeqCst), 1, "lock released once");
        assert_eq!(run.nas.watches.load(std::sync::atomic::Ordering::SeqCst), 2, "one initial watch plus one renewal after the single 401");
        assert!(!run.journal_file.exists());
    }

    #[test]
    fn fix026_a02_partial_reply_persists_resume_and_releases_lock() {
        let content = b"body receiving 206 partial reply with a healthy journal";
        let run = a02_run(content, A02Mode::Reply { status: 206, headers: vec![], commit: false }, false);
        assert!(run.result.is_err(), "206 partial commit must not report upload success");
        assert_eq!(run.nas.release.load(std::sync::atomic::Ordering::SeqCst), 1, "confirmed partial receipt releases lock once");
        assert_eq!(run.nas.posts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(run.journal_file.exists(), "resume journal retained for next attempt");
        assert!(run.lock_dirs.is_empty(), "lock directory removed");
    }

    #[test]
    fn loopback_streams_large_upload_and_download_with_content_length() {
        let length = 256 * 1024 * 1024 + 9;
        let tail = b"endmarker";
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let mut source = tempfile::tempfile_in(dir.path()).unwrap();
        source
            .seek(SeekFrom::Start(length - tail.len() as u64))
            .unwrap();
        source.write_all(tail).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            let mut reader = BufReader::new(&socket);
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                assert!(!line.is_empty());
                headers.push_str(&line.to_ascii_lowercase());
            }
            assert!(headers.contains(&format!("content-length: {length}\r\n")));
            if headers.contains("expect: 100-continue") {
                (&socket)
                    .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                    .unwrap();
            }
            assert_eq!(
                io::copy(&mut (&mut reader).take(length - 9), &mut io::sink()).unwrap(),
                length - 9
            );
            let mut end = [0; 9];
            reader.read_exact(&mut end).unwrap();
            assert_eq!(&end, tail);
            write!(socket,"HTTP/1.1 409 Conflict\r\nx-result: nodiff\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n").unwrap();
            io::copy(&mut io::repeat(0x42).take(length - 9), &mut socket).unwrap();
            socket.write_all(tail).unwrap();
        });
        let response =
            crate::proto::http::post_file(&format!("http://{addr}/sync/gendiff"), &[], &mut source, true)
                .unwrap();
        let mut target = tempfile::tempfile_in(dir.path()).unwrap();
        full_body(response, length, &mut target).unwrap();
        assert_eq!(target.metadata().unwrap().len(), length);
        target.rewind().unwrap();
        let mut first = [0];
        target.read_exact(&mut first).unwrap();
        assert_eq!(&first, b"B");
        target.seek(SeekFrom::End(-9)).unwrap();
        let mut last = [0; 9];
        target.read_exact(&mut last).unwrap();
        assert_eq!(&last, tail);
        server.join().unwrap();
    }
}
