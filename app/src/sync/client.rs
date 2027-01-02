//! Validated full-transfer contracts, separate from the Web login protocol.

use crate::name_experiment::{NamePolicySnapshot, NamePolicySource, PolicyRequirement};
use crate::proto::http::Response;
use crate::proto::fnos_ws::b64_encode;
use super::remote::RemoteEntry;
use super::wire::Context;
use crate::proto::{addr::Target, fnos_session::{Session, LoginInfo}, ws::{WsClient, Frame, WsError}};
use std::sync::{Arc, Mutex, atomic::{AtomicBool, AtomicU64, Ordering}};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
mod account;
mod local_changes;
pub(in crate::sync) use local_changes::Cursor as LocalPublicationCursor;
mod capabilities;
pub(super) mod resume;
mod upload_journal;
pub(super) mod feed;
pub(crate) use feed::view_building;
pub(crate) use feed::event_pages_pending;
pub(crate) use account::AccountAuth;
mod streaming;
mod preview;
mod directory_remove;
mod events;
pub(crate) use events::{ChangeHints, Changes};
#[cfg(test)]
pub(crate) mod reconnect_tests;
#[cfg(test)]
mod native_contract_tests;
#[cfg(test)]
mod native_rename_tests;
#[cfg(test)]
pub(crate) mod team_folder_tests;
mod publication;
mod rename;
pub(crate) use publication::unconfirmed_publication;
pub(crate) use publication::is_publication_artifact;

pub const MAX_FILE_BYTES: u64 = 256 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(12);

// Only an explicit authentication rejection proves a write was not accepted.
// Transport errors and ambiguous acknowledgements must never be replayed here.
fn with_auth_retry<T>(mut request: impl FnMut(bool) -> Result<(u16, T), String>) -> Result<T, String> {
    with_auth_retry_classified(&mut request)
}

fn with_auth_retry_classified<T, E>(mut request: impl FnMut(bool) -> Result<(u16, T), E>) -> Result<T, E> {
    let (status, response) = request(false)?;
    if status == 401 {
        drop(response);
        request(true).map(|(_, response)| response)
    } else {
        Ok(response)
    }
}

enum RequestFailure {
    BeforeSend(String),
    Uncertain(String),
}

impl RequestFailure {
    fn detail(self) -> String {
        match self { Self::BeforeSend(detail) | Self::Uncertain(detail) => detail }
    }
}

fn authorization(ctx: &Context, path: &str, nonce: u64, tm: u128) -> Result<String, String> {
    let mut payload = nonce.to_be_bytes().to_vec();
    payload.extend_from_slice(&tm.to_be_bytes());
    payload.extend_from_slice(super::gateway::encode_path(path).as_bytes());
    Ok(format!("Bearer {}", b64_encode(&ctx.encrypt(&payload)?)))
}

#[derive(Clone, Copy)]
enum Value<'a> { Number(u64), Bytes(&'a [u8]), Fixed }
struct Fields<'a>(Vec<(u32, Value<'a>)>);

fn varint(data: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = *data.get(*pos).ok_or("protobuf 数据不完整")?;
        *pos += 1;
        if shift == 63 && byte > 1 { return Err("protobuf 整数溢出".into()); }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 { return Ok(value); }
    }
    Err("protobuf 整数溢出".into())
}

impl<'a> Fields<'a> {
    fn parse(data: &'a [u8]) -> Result<Self, String> {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < data.len() {
            let tag = varint(data, &mut pos)?;
            if tag >> 3 == 0 || tag >> 3 > 0x1fffffff { return Err("protobuf 字段号错误".into()); }
            let value = match tag & 7 {
                0 => Value::Number(varint(data, &mut pos)?),
                1 | 2 | 5 => {
                    let len = match tag & 7 {
                        1 => 8, 5 => 4,
                        _ => usize::try_from(varint(data, &mut pos)?).map_err(|_| "protobuf 长度溢出")?,
                    };
                    let end = pos.checked_add(len).ok_or("protobuf 长度溢出")?;
                    let bytes = data.get(pos..end).ok_or("protobuf 数据不完整")?;
                    pos = end;
                    if tag & 7 == 2 { Value::Bytes(bytes) } else { Value::Fixed }
                }
                _ => return Err("不支持的 protobuf wire type".into()),
            };
            out.push(((tag >> 3) as u32, value));
        }
        Ok(Self(out))
    }

    fn value(&self, field: u32) -> Result<Option<Value<'a>>, String> {
        let mut items = self.0.iter().filter(|(n,_)| *n == field);
        let first = items.next().map(|(_,v)| *v);
        if items.next().is_some() { return Err("protobuf 响应字段重复".into()); }
        Ok(first)
    }

    fn bytes(&self, field: u32) -> Result<Option<&'a [u8]>, String> {
        match self.value(field)? {
            Some(Value::Bytes(b)) => Ok(Some(b)), None => Ok(None),
            _ => Err("protobuf 字段类型错误".into()),
        }
    }

    fn number(&self, field: u32) -> Result<Option<u64>, String> {
        match self.value(field)? {
            Some(Value::Number(n)) => Ok(Some(n)), None => Ok(None),
            _ => Err("protobuf 字段类型错误".into()),
        }
    }

    fn single_action(&self, first: u32, last: u32) -> Result<(), String> {
        if self.0.iter().filter(|(field,_)| *field >= first && *field <= last).count() > 1 {
            return Err("protobuf 响应包含互斥 action".into());
        }
        Ok(())
    }
}

fn handshake_reply(data: &[u8]) -> Result<(), String> {
    let fields = Fields::parse(data)?;
    fields.single_action(1,9)?;
    let reply = Fields::parse(fields.bytes(4)?.ok_or("缺少同步握手响应")?)?;
    let nasid = reply.bytes(1)?.ok_or("握手缺少 NAS ID")?;
    if nasid.is_empty() || std::str::from_utf8(nasid).is_err() { return Err("握手 NAS ID 错误".into()); }
    Ok(())
}

/// false means an unrelated message/request; true is a matching successful ACK.
fn watch_ack(data: &[u8], req_id: u64) -> Result<bool, String> {
    let fields = Fields::parse(data)?;
    fields.single_action(1,9)?;
    let Some(action) = fields.bytes(6)? else { return Ok(false); };
    let action = Fields::parse(action)?;
    action.single_action(2,u32::MAX)?;
    if action.number(1)? != Some(req_id) { return Ok(false); }
    let response = Fields::parse(action.bytes(5)?.ok_or("缺少 AddWatchResp")?)?;
    if let Some(watch) = response.bytes(1)? {
        let watch = Fields::parse(watch)?;
        if let Some((variant, _)) = watch.0.first() {
            let name = match variant {
                1 => "Error", 2 => "PemDenied", 3 => "NoAclSupport", 4 => "Noacl", 5 => "PathNotExists", _ => "未知错误",
            };
            return Err(format!("监听请求被拒绝（{name}）"));
        }
    }
    Ok(true)
}

fn token_keepalive_ack(data: &[u8], req_id: u64) -> Result<bool, String> {
    let fields = Fields::parse(data)?;
    fields.single_action(1, 9)?;
    let Some(action) = fields.bytes(6)? else { return Ok(false); };
    let action = Fields::parse(action)?;
    action.single_action(2, u32::MAX)?;
    if action.number(1)? != Some(req_id) { return Ok(false); }
    let response = Fields::parse(action.bytes(3)?.ok_or("缺少 Token 保活响应")?)?;
    match response.number(1)? {
        Some(1) => Ok(true),
        None | Some(0) => Err("NAS Token 保活请求被拒绝，请重新连接账号".into()),
        _ => Err("NAS Token 保活响应无效".into()),
    }
}

fn enable_token_keepalive(ws: &mut WsClient, ctx: &Context, login: &LoginSession) -> Result<(), String> {
    // Certified NAS contract: RefreshToken carries the current token, and
    // the server starts its own token keeper after identity verification.
    let request = 2;
    let mut refresh = Vec::new(); blob(&mut refresh, 1, login.info.token.as_bytes());
    let mut control = Vec::new(); number(&mut control, 1, request); blob(&mut control, 2, &refresh);
    let mut message = Vec::new(); blob(&mut message, 6, &control);
    ws.send_binary(&ctx.encrypt(&message)?).map_err(|e| e.to_string())?;
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if Instant::now() >= deadline { return Err("NAS Token 保活响应超时".into()); }
        let plain = ctx.decrypt(&read_binary(ws)?)?;
        if token_keepalive_ack(&plain, request)? { return Ok(()); }
        if let Some(pong) = heartbeat_reply(&plain)? { ws.send_binary(&ctx.encrypt(pong)?).map_err(|e| e.to_string())?; }
    }
}

fn valid_absolute(path: &str) -> bool {
    path.starts_with('/') && path.len() > 1 && !path.contains('\0') && !path.contains('\\')
        && path[1..].split('/').all(|p| !p.is_empty() && p != "." && p != "..")
}

pub(crate) fn checked_path(root: &str, path: &str) -> Result<(), String> {
    if !valid_absolute(root) || !valid_absolute(path)
        || !path.strip_prefix(root).is_some_and(|rest| rest.starts_with('/') && rest.len() > 1) {
        return Err("文件路径必须位于已注册的同步根内，且不能包含 . 或 ..".into());
    }
    Ok(())
}

fn upload_generation(response: &Response) -> Result<u64, String> {
    if response.status != 200 { return Err(format!("上传预检失败：HTTP {}", response.status)); }
    if response.header("x-need-rsync") != Some("false") { return Err("服务端要求增量上传，当前只支持新文件全量上传".into()); }
    response.header("x-path-generation").ok_or("上传预检缺少路径世代")?
        .parse().map_err(|_| "上传路径世代格式错误".into())
}

fn peer_key(ctx: &Context, frame: &[u8]) -> Result<Vec<u8>, String> {
    let outer = Fields::parse(frame)?;
    outer.single_action(1,9)?;
    let key = Fields::parse(outer.bytes(2)?.ok_or("缺少服务端密钥响应")?)?;
    let plain = ctx.decrypt(key.bytes(1)?.ok_or("缺少服务端公钥")?)?;
    if plain.len() != 32 { return Err("服务端公钥长度错误".into()); }
    Ok(plain)
}
fn heartbeat_reply(data: &[u8]) -> Result<Option<&'static [u8]>, String> {
    let fields = Fields::parse(data)?;
    fields.single_action(1,9)?;
    if let Some(ping) = fields.bytes(8)? {
        if !ping.is_empty() { return Err("应用层 Ping 格式错误".into()); }
        return Ok(Some(b"\x4a\x00"));
    }
    Ok(None)
}
#[derive(Debug)]
enum ListingError {
    IncompleteMetadata,
    Invalid(&'static str),
}
impl ListingError {
    fn message(self) -> &'static str {
        match self {
            Self::IncompleteMetadata => "目录元数据暂不可用（文件条目缺少大小）",
            Self::Invalid(message) => message,
        }
    }
}

fn parse_files(value: &serde_json::Value) -> Result<Vec<RemoteFile>, ListingError> {
    let rows = value.as_array().ok_or(ListingError::Invalid("目录响应缺少 files 数组"))?;
    let mut parsed = Vec::with_capacity(rows.len());
    for file in rows {
        let name = file.get("name").and_then(|v| v.as_str()).ok_or(ListingError::Invalid("目录条目缺少名称"))?;
        if name.is_empty() || name.contains(['/', '\0']) || name == "." || name == ".." {
            return Err(ListingError::Invalid("目录条目名称无效"));
        }
        // Linux NAME_MAX is 255 bytes per component. Skip this NAS entry
        // without invalidating its siblings or treating the name as a delete.
        if name.len() > 255 { continue; }
        let is_dir = match file.get("dir") {
            Some(serde_json::Value::Bool(b)) => *b,
            Some(v) => match v.as_u64() { Some(0) => false, Some(1) => true, _ => return Err(ListingError::Invalid("目录标记无效")) },
            None => false,
        };
        let size = if is_dir { 0 } else {
            file.get("size").ok_or(ListingError::IncompleteMetadata)?.as_u64()
                .ok_or(ListingError::Invalid("文件条目大小无效"))?
        };
        // Rewritten files can get a new btim even if mtime was preserved.
        // For directories, btim survives changes to the child listing.
        parsed.push(RemoteFile {
            name: name.into(),
            size,
            is_dir,
            mtime: file.get("mtim").and_then(|v| v.as_u64()).unwrap_or(0),
            btim: file.get("btim").and_then(|v| v.as_u64()).unwrap_or(0),
        });
    }
    Ok(parsed)
}
fn require_new(files: &[RemoteFile], name: &str) -> Result<(), String> {
    if files.iter().any(|f| f.name == name) { return Err("目标路径已存在；当前只支持新文件上传".into()); }
    Ok(())
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct RemoteFile { pub name: String, pub size: u64, pub is_dir: bool, pub mtime:u64, pub btim:u64 }

impl RemoteFile {
    pub(crate) fn directory_entry(&self, path: String) -> super::remote::RemoteEntry {
        super::remote::RemoteEntry { content_hash: None,
            server_revision: None,
            path,
            is_dir: true,
            directory_birth_time: (self.btim != 0).then_some(self.btim),
            size: 0,
            mtime: self.mtime,
            fingerprint: String::new(),
            version: 0,
            content_version: 0,
            generation: 0,
        }
    }
}

/// Web login remains alive alongside the separately authenticated sync socket.
#[derive(Clone)]
pub struct LoginSession {
    target: Target,
    verify: bool,
    account: Arc<AccountAuth>,
    info: LoginInfo,
    generation: u64,
    device_id: String,
    device_username: String,
}

#[derive(Debug)]
pub(crate) struct DirectoryCatalog {
    pub(crate) roots: Vec<String>,
    pub(crate) warning: Option<String>,
}

// Only explicit boolean denials count. Volume, ownership and recycle-bin
// metadata do not establish write access. Older servers can omit these fields.
fn read_only(fields: &serde_json::Map<String, serde_json::Value>) -> bool {
    fields.get("readOnly").and_then(|v| v.as_bool()) == Some(true)
        || fields.get("canWrite").and_then(|v| v.as_bool()) == Some(false)
}

fn directory_rejection(response: &crate::proto::fnos_ws::Response) -> String {
    // Do not display untrusted server text or interpret undocumented errno values.
    let message = response.errmsg.as_deref().unwrap_or_default().trim().to_ascii_lowercase();
    let key = match message.as_str() {
        "no such req" | "unsupported request" | "method not found" => "folder.unsupported",
        "read-only file system" | "read only" | "只读" => "folder.readOnly",
        "access denied" | "team access denied" | "permission denied" | "forbidden" | "无权访问" | "权限不足" => "folder.denied",
        "no such file or directory" | "not found" | "目录不存在" => "folder.unavailable",
        "file exists" | "already exists" => "folder.exists",
        _ => "folder.requestFailed",
    };
    match response.errno {
        Some(code) => format!("{key} (errno={code})"),
        None => key.to_owned(),
    }
}

impl LoginSession {
    pub(crate) fn uid(&self) -> i64 { self.info.uid }
    pub(crate) fn nas_id(&self) -> &str { &self.info.machine_id }
    pub fn login(target: Target, credentials: &std::path::Path) -> Result<Self, String> {
        let (user, password) = crate::proto::fnos_session::load_credentials(credentials)
            .ok_or("无法读取凭据文件（需要 user= 和 password=）")?;
        Self::login_password(target, &user, &password)
    }

    pub fn login_password(target: Target, user: &str, password: &str) -> Result<Self, String> {
        Self::login_with_verify(target, user, password, !crate::proto::http::insecure())
    }

    pub fn login_with_verify(target: Target, user: &str, password: &str, verify: bool) -> Result<Self, String> {
        AccountAuth::with_credentials(target, user, password, verify, None, String::new()).login()
    }

    fn directory_read(&mut self, request: &str, data: serde_json::Value) -> Result<crate::proto::fnos_ws::Response, String> {
        self.account.call(request, data, true)
    }

    fn files_value(&mut self, request: &str, data: serde_json::Value) -> Result<serde_json::Value, String> {
        let response = self.directory_read(request,data)?;
        if !response.is_ok() { return Err(directory_rejection(&response)); }
        response.extra.get("files").cloned().ok_or("目录响应缺少 files".into())
    }

    pub fn shares(&mut self) -> Result<Vec<String>, String> {
        let catalog = self.catalog()?;
        if let Some(warning) = catalog.warning { return Err(warning); }
        Ok(catalog.roots)
    }

    pub(crate) fn catalog(&mut self) -> Result<DirectoryCatalog, String> {
        let personal = self.private_shares();
        let team = self.team_shares();
        let (mut roots, warning) = match (personal, team) {
            (Ok(mut personal), Ok(team)) => { personal.extend(team); (personal, None) },
            (Ok(personal), Err(team)) => (personal, Some(format!("folder.teamFiles · {team}"))),
            (Err(personal), Ok(team)) => (team, Some(format!("folder.myFiles · {personal}"))),
            (Err(personal), Err(team)) => return Err(format!("folder.myFiles · {personal} / folder.teamFiles · {team}")),
        };
        roots.sort();
        roots.dedup();
        Ok(DirectoryCatalog { roots, warning })
    }

    #[cfg(test)]
    pub(crate) fn shares_for_path(&mut self, path: &str) -> Result<Vec<String>, String> {
        Ok(self.picker_shares(path)?.0)
    }

    fn picker_shares(&mut self, path: &str) -> Result<(Vec<String>, bool), String> {
        if !valid_absolute(path) { return Err("NAS 目录路径必须是规范的绝对路径".into()); }
        let mut parts = path[1..].split('/');
        let volume = parts.next().and_then(|part| part.strip_prefix("vol"))
            .and_then(|volume| volume.parse::<u64>().ok());
        let owner = parts.next().ok_or("NAS 目录缺少所属分类")?;
        if volume.is_none() || parts.next().is_none() {
            return Err("请选择个人或团队目录内的 NAS 路径".into());
        }
        let (mut roots, restricted) = if owner == "@team" { self.share_rows(true, path)? }
            else if owner.parse::<u64>().is_ok() { self.share_rows(false, path)? }
            else { return Err("请选择个人或团队目录内的 NAS 路径".into()); };
        roots.sort();
        roots.dedup();
        Ok((roots, restricted))
    }

    pub(crate) fn picker_listing(&mut self, path: &str) -> Result<(Vec<RemoteFile>, bool), String> {
        let (roots, restricted) = self.picker_shares(path)?;
        if !roots.iter().any(|root| std::path::Path::new(path).starts_with(root)) {
            return Err("请选择账号可访问的 NAS 共享目录".into());
        }
        self.picker_contents(path, &roots, restricted)
    }

    fn picker_contents(&mut self, path: &str, roots: &[String], mut restricted: bool)
        -> Result<(Vec<RemoteFile>, bool), String>
    {
        if !roots.iter().any(|root| root == path) {
            let (parent, name) = path.rsplit_once('/').ok_or("folder.unavailable")?;
            let (siblings, child_restricted) = self.list_access(parent, Some(name))?;
            restricted |= child_restricted;
            if !siblings.iter().any(|row| row.name == name && row.is_dir) {
                return Err("folder.unavailable".into());
            }
        }
        let (files, denied) = self.list_access(path, None)?;
        Ok((files, restricted || denied))
    }

    /// Only offer personal volumes already reported for the signed-in UID.
    pub(crate) fn create_picker_folder(&mut self, parent: &str, name: &str) -> Result<String, String> {
        use std::path::Path;
        let target = format!("{parent}/{name}");
        if !valid_absolute(&target) || name.contains('/') || is_publication_artifact(name) {
            return Err("wizard.invalidFolderName".into());
        }
        let (roots, restricted) = self.picker_shares(&target)?;
        let personal_volume = parent.rsplit_once('/').is_some_and(|(_, owner)| owner == self.uid().to_string())
            && roots.iter().any(|root| Path::new(root).parent() == Some(Path::new(parent)));
        if !personal_volume && !roots.iter().any(|root| Path::new(parent).starts_with(root)) {
            return Err("请选择账号可访问的 NAS 共享目录".into());
        }
        if roots.contains(&target) { return Err("folder.exists".into()); }
        if !personal_volume {
            let (files, restricted) = self.picker_contents(parent, &roots, restricted)?;
            if restricted { return Err("folder.readOnly".into()); }
            if files.iter().any(|f| f.name == name) { return Err("folder.exists".into()); }
        }
        let response = self.account.call("file.mkdir", serde_json::json!({"path":target.trim_start_matches('/')}), false)?;
        if !response.is_ok() || response.errno.is_some_and(|code| code != 0) {
            return Err(directory_rejection(&response));
        }
        let verified = if personal_volume { self.private_shares()?.contains(&target) }
            else { self.list(parent)?.iter().any(|f| f.name == name && f.is_dir) };
        if !verified { return Err("folder.unverified".into()); }
        Ok(target)
    }

    fn private_shares(&mut self) -> Result<Vec<String>, String> {
        Ok(self.share_rows(false, "")?.0)
    }

    fn team_shares(&mut self) -> Result<Vec<String>, String> {
        Ok(self.share_rows(true, "")?.0)
    }

    fn share_rows(&mut self, team: bool, selected: &str) -> Result<(Vec<String>, bool), String> {
        let mut restricted = false;
        let method = if team { "file.team.lsDir" } else { "file.lsDir" };
        let value = self.files_value(method, serde_json::json!({}))?;
        let roots = value.as_array().ok_or("共享目录响应无效")?.iter().map(|item| {
            let name = item.get("name").and_then(|v| v.as_str()).ok_or("共享目录缺少名称")?;
            let vol = item.get("v").and_then(|v| v.as_u64()).ok_or("共享目录缺少卷号")?;
            let owner = if team { "@team".to_owned() } else {
                item.get("uid").and_then(|v| v.as_u64()).ok_or("共享目录缺少 UID")?.to_string()
            };
            let path = format!("/vol{vol}/{owner}/{name}");
            if !valid_absolute(&path) || name.contains('/') { return Err("共享目录路径无效".into()); }
            if std::path::Path::new(selected).starts_with(&path) && item.as_object().is_some_and(read_only) {
                restricted = true;
            }
            Ok(path)
        }).collect::<Result<_, String>>()?;
        Ok((roots, restricted))
    }

    pub(crate) fn list(&mut self, path: &str) -> Result<Vec<RemoteFile>, String> {
        Ok(self.list_access(path, None)?.0)
    }

    fn list_access(&mut self, path: &str, selected_child: Option<&str>)
        -> Result<(Vec<RemoteFile>, bool), String>
    {
        // Native uploads can rename their temporary file between readdir and
        // stat. Re-observe the whole directory; never publish a partial list.
        for attempt in 0..3 {
            crate::traffic::checkpoint().map_err(|error| error.to_string())?;
            let response=self.directory_read("file.ls",serde_json::json!({"path":path.trim_start_matches('/')}))?;
            if !response.is_ok() { return Err(directory_rejection(&response)); }
            let mut denied = selected_child.is_none() && read_only(&response.extra);
            if let Some(value)=response.extra.get("files") {
                match parse_files(value) {
                    Ok(files) => {
                        if let Some(child) = selected_child {
                            denied = value.as_array().is_some_and(|rows| rows.iter().any(|item|
                                item.get("name").and_then(|v| v.as_str()) == Some(child)
                                    && item.as_object().is_some_and(read_only)));
                        }
                        return Ok((files, denied));
                    }
                    Err(ListingError::IncompleteMetadata) if attempt < 2 => continue,
                    Err(error) => return Err(error.message().into()),
                }
            }
            // Empty legacy directories can return only result:succ. Establish
            // existence separately so a removed/inaccessible root is never empty.
            // Keep personal empty-directory verification independent of the
            // team API. Team roots must be proved by their own account catalog.
            let roots = if path.split('/').nth(2) == Some("@team") {
                self.team_shares()?
            } else { self.private_shares()? };
            if roots.iter().any(|p|p==path){return Ok((Vec::new(), denied));}
            let (parent,name)=path.rsplit_once('/').ok_or("目录路径无效")?;
            if !parent.is_empty()&&self.list(parent)?.iter().any(|f|f.name==name&&f.is_dir){return Ok((Vec::new(), denied));}
            return Err("空目录响应无法确认路径存在；停止扫描以避免误删".into());
        }
        Err("目录元数据重试未收敛".into())
    }
}

fn random_u64() -> Result<u64, String> {
    use ring::rand::SecureRandom;
    let mut bytes = [0;8];
    ring::rand::SystemRandom::new().fill(&mut bytes).map_err(|_| "无法生成同步随机数")?;
    Ok(u64::from_le_bytes(bytes))
}

pub fn uuid() -> Result<String, String> {
    use ring::rand::SecureRandom;
    let mut bytes = [0;16];
    ring::rand::SystemRandom::new().fill(&mut bytes).map_err(|_| "无法生成会话 UUID")?;
    bytes[6] = (bytes[6] & 15) | 64;
    bytes[8] = (bytes[8] & 63) | 128;
    let hex = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    Ok(format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]))
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 { out.push((value as u8 & 127) | 128); value >>= 7; }
    out.push(value as u8);
}
fn number(out: &mut Vec<u8>, field: u32, value: u64) {
    put_varint(out, (field as u64) << 3); put_varint(out, value);
}
fn blob(out: &mut Vec<u8>, field: u32, data: &[u8]) {
    put_varint(out, ((field as u64) << 3) | 2); put_varint(out, data.len() as u64); out.extend_from_slice(data);
}

fn read_binary(ws: &mut WsClient) -> Result<Vec<u8>, String> {
    let deadline = Instant::now() + TIMEOUT;
    while Instant::now() < deadline {
        match ws.read_frame().map_err(|e| e.to_string())? {
            Frame::Binary(b) => return Ok(b),
            Frame::Ping(_) | Frame::Pong(_) => continue,
            _ => return Err("同步事件通道返回非二进制消息或已关闭".into()),
        }
    }
    Err("同步事件响应超时".into())
}

struct EventWorker {
    #[cfg(test)]
    observed: Arc<Mutex<Vec<Vec<u8>>>>,
    stop: Arc<AtomicBool>,
    error: Arc<Mutex<Option<String>>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    shutdown: std::net::TcpStream,
    commands: std::sync::mpsc::Sender<ChannelCommand>,
}

enum ChannelCommand {
    Add { lease: u64, root: String, ops: u64, uid: i64, mode: u64, token: String, hints: ChangeHints,
        reply: std::sync::mpsc::Sender<Result<(), String>> },
    Release { ops: u64, lease: u64, flushed: Option<std::sync::mpsc::Sender<()>> },
}

struct AccountChannel {
    worker: EventWorker,
    ctx: Arc<Context>,
    connid: u64,
    server: capabilities::ServerInfo,
    next_lease: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct AccountChannels {
    generation: u64,
    connections: std::collections::BTreeMap<u64, std::sync::Weak<AccountChannel>>,
}

struct ConnectionMigration {
    identity: String,
    connid: u64,
    ops: u64,
    checked: Mutex<(Option<Instant>, bool)>,
}

impl ConnectionMigration {
    fn ready(&self) -> bool {
        let mut checked = self.checked.lock().unwrap();
        if checked.0.is_some_and(|at| at.elapsed() < Duration::from_secs(1)) { return checked.1; }
        // An unreadable or corrupt record cannot prove that recovery completed.
        checked.1 = matches!(upload_journal::UploadJournal::pending_connection(
            &crate::session::config_dir().join("upload-resume"), &self.identity, self.connid, self.ops), Ok(false));
        checked.0 = Some(Instant::now());
        checked.1
    }
}

struct EventLease {
    channel: Arc<AccountChannel>,
    ops: u64,
    lease: u64,
    released: Arc<AtomicBool>,
    #[cfg(test)]
    observed: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl EventLease {
    fn new(channel: Arc<AccountChannel>, ops: u64, lease: u64) -> Self {
        Self { ops, lease, released: Default::default(),
            #[cfg(test)] observed: channel.worker.observed.clone(), channel }
    }
    fn check(&self) -> Result<(), String> {
        if self.released.load(Ordering::Acquire) { return Err("同步监听已停止，等待重新连接".into()); }
        self.channel.worker.check()
    }
    fn retire(&mut self) {
        if !self.released.load(Ordering::Acquire) {
            let (flushed,done) = std::sync::mpsc::channel();
            let _ = self.channel.worker.commands.send(ChannelCommand::Release {
                ops:self.ops, lease:self.lease, flushed:Some(flushed) });
            self.released.store(true, Ordering::Release);
            // Flush every release before dropping its Arc, including concurrent
            // final leases. This is local transmission only; DelWatch has no ACK.
            let _ = done.recv_timeout(Duration::from_millis(1500));
            if Arc::strong_count(&self.channel) == 1 { self.channel.worker.retire(); }
        }
    }
}
impl Drop for EventLease { fn drop(&mut self) { self.retire(); } }

impl AccountChannel {
    fn add(self: &Arc<Self>, login: &LoginSession, root: String, ops: u64, mode: u64, hints: ChangeHints) -> Result<EventLease, String> {
        self.worker.check()?;
        let lease = self.next_lease.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| "共享监听请求计数耗尽")? + 1;
        let (reply, result) = std::sync::mpsc::channel();
        self.worker.commands.send(ChannelCommand::Add { lease, root, ops, uid: login.uid(), mode,
            token: login.info.token.clone(), hints, reply }).map_err(|_| "同步会话已停止")?;
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Err(error) = crate::traffic::checkpoint() {
                let _ = self.worker.commands.send(ChannelCommand::Release { ops, lease, flushed:None });
                return Err(error.to_string());
            }
            match result.recv_timeout(Duration::from_millis(50)) {
                Ok(result) => { result?; return Ok(EventLease::new(self.clone(), ops, lease)); },
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) if Instant::now() < deadline => self.worker.check()?,
                _ => { let _ = self.worker.commands.send(ChannelCommand::Release { ops, lease, flushed:None }); return Err("添加共享监听响应超时".into()); },
            }
        }
    }
}

impl EventWorker {
    fn remove_watch(ws: &mut WsClient, ctx: &Context, root: &str, ops: u64, request: u64) -> Result<(), String> {
        // NAS 0.20.17: CtlDelWatch field 6 requires ops_hash AND path.
        // Certified by before/after file-event observation on two roots.
        let mut watch = Vec::new(); number(&mut watch,1,ops); blob(&mut watch,2,root.as_bytes());
        let mut control = Vec::new(); number(&mut control,1,request); blob(&mut control,6,&watch);
        let mut message = Vec::new(); blob(&mut message,6,&control);
        ws.send_binary(&ctx.encrypt(&message)?).map_err(|error|error.to_string())
    }

    fn start(mut ws: WsClient, ctx: Arc<Context>, root: String, ops: u64, hints: ChangeHints) -> Result<Self, String> {
        let shutdown = ws.shutdown_handle().map_err(|e| e.to_string())?;
        ws.set_timeouts(Duration::from_secs(1)).map_err(|e| e.to_string())?;
        let stop = Arc::new(AtomicBool::new(false));
        let error = Arc::new(Mutex::new(None));
        let (commands, incoming) = std::sync::mpsc::channel();
        let (stop_worker, error_worker) = (stop.clone(), error.clone());
        #[cfg(test)]
        let observed = Arc::new(Mutex::new(Vec::new()));
        #[cfg(test)]
        let received = observed.clone();
        let thread = std::thread::spawn(move || {
            let mut last_ping = Instant::now();
            let mut last_received = last_ping;
            let mut watches = std::collections::BTreeMap::from([(ops, (1, root, hints))]);
            let mut pending: std::collections::BTreeMap<u64, (u64, Instant, std::sync::mpsc::Sender<Result<(), String>>)> = Default::default();
            let result = (|| -> Result<(), String> {
                while !stop_worker.load(Ordering::Relaxed) {
                    while let Ok(command) = incoming.try_recv() {
                        match command {
                            ChannelCommand::Release { ops, lease, flushed } => {
                                if watches.get(&ops).is_some_and(|(id,_,_)| *id == lease) {
                                    if let Some((_,root,_)) = watches.remove(&ops) { Self::remove_watch(&mut ws,&ctx,&root,ops,lease)?; }
                                }
                                pending.remove(&lease);
                                if let Some(flushed) = flushed { let _ = flushed.send(()); }
                            }
                            ChannelCommand::Add { lease, root, ops, uid, mode, token, hints, reply } => {
                                if watches.contains_key(&ops) { let _ = reply.send(Err("共享监听 ops 已被使用".into())); continue; }
                                let mut watch = Vec::new(); number(&mut watch,1,ops); blob(&mut watch,2,root.as_bytes()); blob(&mut watch,3,b"");
                                number(&mut watch,4,uid as u64); number(&mut watch,5,mode); blob(&mut watch,6,token.as_bytes());
                                let mut control = Vec::new(); number(&mut control,1,lease); blob(&mut control,4,&watch);
                                let mut message = Vec::new(); blob(&mut message,6,&control);
                                ws.send_binary(&ctx.encrypt(&message)?).map_err(|e|e.to_string())?;
                                watches.insert(ops,(lease,root,hints)); pending.insert(lease,(ops,Instant::now(),reply));
                            }
                        }
                    }
                    let expired: Vec<_> = pending.iter().filter(|(_, (_,at,_))| at.elapsed() >= TIMEOUT).map(|(id,_)|*id).collect();
                    for id in expired { if let Some((ops,_,reply))=pending.remove(&id) {
                        if let Some((_,root,_))=watches.remove(&ops) { Self::remove_watch(&mut ws,&ctx,&root,ops,id)?; }
                        let _=reply.send(Err("添加共享监听响应超时".into()));
                    } }
                    if last_received.elapsed() >= Duration::from_secs(20) {
                        for (_,_,hints) in watches.values() { hints.rescan(); }
                        return Err("io: 同步事件通道心跳超时，等待重新连接".into());
                    }
                    if last_ping.elapsed() >= Duration::from_secs(5) {
                        ws.send_binary(&ctx.encrypt(b"\x42\x00")?).map_err(|e| e.to_string())?;
                        last_ping = Instant::now();
                    }
                    match ws.read_frame() {
                        Ok(Frame::Binary(b)) => {
                            let plain = ctx.decrypt(&b)?;
                            last_received = Instant::now();
                            for (ops,(_,root,hints)) in &watches { if hints.record(&plain,root,*ops).is_err() { hints.rescan(); } }
                            let requests:Vec<_>=pending.keys().copied().collect();
                            for id in requests {
                                match watch_ack(&plain,id) {
                                    Ok(false) => {},
                                    result => if let Some((ops,_,reply))=pending.remove(&id) {
                                        let accepted=result.map(|_|());
                                        let rejected=accepted.is_err();
                                        let abandoned=reply.send(accepted).is_err();
                                        if abandoned || rejected {
                                            if let Some((_,root,_))=watches.remove(&ops) {
                                                if abandoned && !rejected { Self::remove_watch(&mut ws,&ctx,&root,ops,id)?; }
                                            }
                                        }
                                    },
                                }
                            }
                            #[cfg(test)]
                            if received.lock().unwrap().len() < 128 {
                                received.lock().unwrap().push(plain.clone());
                            }
                            if let Some(pong) = heartbeat_reply(&plain)? {
                                ws.send_binary(&ctx.encrypt(pong)?).map_err(|e| e.to_string())?;
                            }
                        }
                        Ok(Frame::Close) => return Err("同步事件通道已关闭".into()),
                        Ok(Frame::Text(_)) => return Err("同步事件通道返回文本消息".into()),
                        Ok(Frame::Ping(_) | Frame::Pong(_)) => { last_received = Instant::now(); },
                        Err(WsError::Timeout) => {},
                        Err(e) => return Err(e.to_string()),
                    }
                }
                Ok(())
            })();
            for (_,(_,_,reply)) in pending { let _=reply.send(Err("共享同步会话已关闭".into())); }
            if let Err(e) = result { if let Ok(mut error) = error_worker.lock() { *error = Some(e); } }
        });
        Ok(Self { stop, error, thread: Mutex::new(Some(thread)), shutdown, commands,
            #[cfg(test)] observed,
        })
    }

    fn retire(&self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.shutdown.shutdown(std::net::Shutdown::Both);
        if let Ok(mut thread) = self.thread.lock() { if let Some(thread) = thread.take() { let _ = thread.join(); } }
    }

    fn check(&self) -> Result<(), String> {
        Self::state(&self.stop, &self.error)
    }
    fn state(stop: &AtomicBool, error: &Mutex<Option<String>>) -> Result<(), String> {
        if stop.load(Ordering::Relaxed) { return Err("同步事件通道已停止，等待重新连接".into()); }
        let error = error.lock().map_err(|_| "同步通道状态不可用")?;
        match &*error { Some(e) => Err(e.clone()), None => Ok(()) }
    }
}

impl Drop for EventWorker {
    fn drop(&mut self) { self.retire(); }
}

fn wire_sync_mode(mode: crate::model::Mode) -> u64 {
    // Verified sync modes: download-only sessions use 2, write-capable sessions use 3.
    if mode == crate::model::Mode::DownloadOnly { 2 } else { 3 }
}

/// Only a completed ECDH handshake plus successful AddWatch constructs this.
/// Requests in flight at once while a directory batch is stamped. A fixed
/// experiment window; 1 is the serial behaviour.
pub(crate) const SIGNATURE_CONCURRENCY: usize = 4;
#[cfg(test)]
thread_local! {
    /// The bound a test chose for its own thread; 0 is the process default.
    static CHOSEN_SIGNATURE_CONCURRENCY: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
/// The bound in effect on this thread. `FNSYNC_SIGNATURE_CONCURRENCY` selects
/// 1 to `SIGNATURE_CONCURRENCY`. A test sets its own thread, so request order
/// stays observable everywhere else.
pub(crate) fn signature_concurrency() -> usize {
    #[cfg(test)]
    let chosen = CHOSEN_SIGNATURE_CONCURRENCY.with(|slot| slot.get());
    #[cfg(not(test))]
    let chosen = 0;
    if chosen != 0 { return chosen; }
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| std::env::var("FNSYNC_SIGNATURE_CONCURRENCY").ok()
        .and_then(|value| value.parse::<usize>().ok())
        .map(|cap| cap.clamp(1, SIGNATURE_CONCURRENCY))
        .unwrap_or(if cfg!(test) { 1 } else { SIGNATURE_CONCURRENCY }))
}
#[cfg(test)]
pub(crate) fn set_signature_concurrency(cap: usize) {
    CHOSEN_SIGNATURE_CONCURRENCY.with(|slot| slot.set(cap.clamp(1, SIGNATURE_CONCURRENCY)));
}

/// Everything a read-only request of an established connection needs. A scope
/// carries the same connid and ops as its client, so parallel requests
/// register nothing on the NAS, and every request draws its own nonce. It
/// never renews a rejected session: the request fails, and the owning client
/// renews through its own path before its next request.
#[derive(Clone)]
pub(crate) struct RequestScope {
    ctx: Arc<Context>,
    connid: u64,
    ops: u64,
    uid: i64,
    token: String,
    sync_mode: crate::model::Mode,
    root: String,
    target: Target,
    verify: bool,
    native_server: bool,
    demand_mode: bool,
    trace: Arc<AtomicU64>,
    rejected: Arc<AtomicBool>,
    released: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    error: Arc<Mutex<Option<String>>>,
}
impl RequestScope {
    /// The event channel the NAS registered for this connection is still the current one.
    fn check(&self) -> Result<(), String> {
        // Once one request of this scope was rejected, stop claiming new work:
        // the owning client renews the session and retries what is left.
        if self.rejected.load(Ordering::Acquire) {
            return Err("401: 会话被拒绝，等待主连接续期".into());
        }
        if self.released.load(Ordering::Acquire) { return Err("同步监听已停止，等待重新连接".into()); }
        EventWorker::state(&self.stop, &self.error)
    }
    pub(crate) fn user_path(&self, path: &str) -> Result<(), String> { user_path(&self.root, path) }
    pub(crate) fn send_request(&self, method: &str, endpoint: super::gateway::Endpoint, path: &str, body: Vec<u8>,
        extras: &[(&str,String)], limit: u64) -> Result<Response, String> {
        self.check()?;
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        let headers = signed_headers(self, endpoint, path, body.len() as u64, extras)?;
        let response = crate::proto::http::request_with_limit(method,&format!("{}{}",self.target.http_base(),endpoint.path()),
            &headers,Some(body),Duration::from_secs(60),limit,self.verify).map_err(|e| format!("{}: {e}", endpoint.path()))?;
        // A rejection stays recorded: a concurrent request's success cannot clear it.
        if response.status == 401 { self.rejected.store(true, Ordering::Release); }
        Ok(response)
    }
    pub(crate) fn stream_request(&self, endpoint: super::gateway::Endpoint, path: &str, body: &mut std::fs::File,
        extras: &[(&str,String)]) -> Result<ureq::http::Response<ureq::Body>, String> {
        self.check()?;
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        let headers = signed_headers(self, endpoint, path, body.metadata().map_err(|e| e.to_string())?.len(), extras)?;
        let response = crate::proto::http::post_file(&format!("{}{}",self.target.http_base(),endpoint.path()),
            &headers,body,self.verify).map_err(|e| format!("{}: {e}", endpoint.path()))?;
        // A rejection stays recorded: a concurrent request's success cannot clear it.
        if response.status().as_u16() == 401 { self.rejected.store(true, Ordering::Release); }
        Ok(response)
    }
}

/// One worker of a stamp window: it takes files until none are left or the
/// task pauses, and leaves what its requests learned in `learned`.
fn signature_window(scope: &RequestScope, files: &[(String, RemoteFile)], results: &[Mutex<Option<Result<RemoteEntry, String>>>],
    next: &std::sync::atomic::AtomicUsize, paused: &AtomicBool, cancel: Option<Arc<crate::traffic::Cancellation>>,
    learned: &Mutex<streaming::SignatureCaches>, shared: &Arc<streaming::SignatureCaches>) {
    // Pause and stop reach every request of this thread.
    if let Some(cancel) = cancel { crate::traffic::bind(cancel); }
    let mut learned_here = streaming::SignatureCaches::default();
    loop {
        let index = next.fetch_add(1, Ordering::Relaxed);
        let Some((path, file)) = files.get(index) else { break; };
        if crate::traffic::checkpoint().is_err() {
            paused.store(true, Ordering::Relaxed);
            continue;
        }
        // Seed this thread's cache with the batch-shared snapshot so already
        // verified versions and fingerprints are read, not re-requested.
        learned_here.versions = shared.versions.clone();
        learned_here.canonical = shared.canonical.clone();
        *results[index].lock().unwrap() =
            Some(scope.stamp_listed(&format!("{}/{path}", scope.root), file, &mut learned_here));
    }
    *learned.lock().unwrap() = learned_here;
}

/// Headers of one request of a connection. Every request draws its own nonce;
/// the shared trace counter keeps ids apart across parallel requests.
fn signed_headers(scope: &RequestScope, endpoint: super::gateway::Endpoint, path: &str, size: u64,
    extras: &[(&str,String)]) -> Result<Vec<(String,String)>, String> {
    if path != scope.root { checked_path(&scope.root,path)?; }
    let nonce = random_u64()?;
    let tm = SystemTime::now().duration_since(UNIX_EPOCH).map_err(|_| "系统时间错误")?.as_millis();
    let trace = scope.trace.try_update(Ordering::AcqRel, Ordering::Acquire, |trace| trace.checked_add(1))
        .map_err(|_| "同步请求计数器耗尽")?;
    let mut headers = vec![
        ("x-file".into(), super::gateway::encode_path(path)),
        ("x-watch-root".into(), super::gateway::encode_path(&scope.root)),
        ("x-connid".into(),scope.connid.to_string()), ("x-trace-id".into(),trace.to_string()),
        ("x-ops-hash".into(),scope.ops.to_string()), ("x-uid".into(),scope.uid.to_string()),
        ("x-sync-mode".into(),wire_sync_mode(scope.sync_mode).to_string()), ("x-nonce".into(),nonce.to_string()), ("x-tm".into(),tm.to_string()),
        ("x-user-token".into(),scope.token.clone()),
        ("Authorization".into(),authorization(&scope.ctx,path,nonce,tm)?),
        ("x-bodylen".into(),size.to_string()), ("Content-Type".into(),"application/octet-stream".into()),
    ];
    if let Some(magic) = endpoint.magic() { headers.insert(0, ("x-magic".into(), magic.to_string())); }
    headers.extend(extras.iter().map(|(k,v)| (k.to_string(),v.clone())));
    Ok(headers)
}

fn user_path(root: &str, path: &str) -> Result<(), String> {
    checked_path(root, path)?;
    if path[root.len()+1..].split('/').any(is_publication_artifact) {
        return Err("路径由同步提交锁占用".into());
    }
    Ok(())
}

pub struct SyncClient {
    name_policy: NamePolicySource,
    policy_snapshot: Option<NamePolicySnapshot>,
    login: LoginSession,
    server: capabilities::ServerInfo,
    root: String,
    logical_identity: Option<String>,
    sync_mode: crate::model::Mode,
    ctx: Arc<Context>,
    connid: u64,
    ops: u64,
    trace: Arc<AtomicU64>,
    event: EventLease,
    changes: ChangeHints,
    versions: std::collections::HashMap<String,(u64,u64)>,
    pub(super) demand_mode: bool,
    canonical: std::collections::HashMap<String,streaming::CanonicalFingerprint>,
    native_baselines: std::collections::HashMap<String, super::remote::RemoteEntry>,
    preview_grants: preview::PreviewGrants,
    publication_uncertain: bool,
    auth_rejected: Arc<AtomicBool>,
    migration: Option<ConnectionMigration>,
}

impl SyncClient {
    pub fn connect(login: LoginSession, root: String) -> Result<Self, String> {
        Self::connect_with_hints(login, root, ChangeHints::default())
    }

    pub fn set_name_policy_source(&mut self, source: NamePolicySource) {
        self.name_policy = source;
        self.policy_snapshot = None;
    }

    pub(super) fn set_name_policy_snapshot(&mut self, snapshot: NamePolicySnapshot) {
        self.policy_snapshot = Some(snapshot);
    }

    pub(super) fn name_policy_snapshot(&self) -> NamePolicySnapshot {
        self.policy_snapshot.unwrap_or_else(|| self.name_policy.current().snapshot)
    }

    #[cfg(test)]
    pub(in crate::sync) fn test_feed_notice(&self, epoch: u64, cursor: u64) {
        let mut body = Vec::new();
        number(&mut body, 1, self.ops);
        number(&mut body, 2, epoch);
        number(&mut body, 3, cursor);
        let mut message = Vec::new();
        blob(&mut message, 11, &body);
        self.changes.record(&message, &self.root, self.ops).unwrap();
    }
    pub(crate) fn changes(&self) -> ChangeHints { self.changes.clone() }

    pub(crate) fn connect_with_hints(login: LoginSession, root: String, changes: ChangeHints) -> Result<Self, String> {
        Self::connect_task(login, root, changes, crate::model::Mode::TwoWay, None)
    }

    pub(crate) fn connect_task(login: LoginSession, root: String, changes: ChangeHints,
        sync_mode: crate::model::Mode, logical_identity: Option<String>) -> Result<Self, String> {
        if !valid_absolute(&root) { return Err("同步根必须是规范的 NAS 绝对路径".into()); }
        let id = uuid()?;
        let ops = changes.operation_id()?;
        let original_connid = changes.connection_id()?;
        let identity = logical_identity.clone().unwrap_or_else(|| format!("{}://{}:{}/{}",
            if login.target.https {"https"} else {"http"}, login.target.host, login.target.port, root));
        let pending_upload = match upload_journal::UploadJournal::pending_connection(
            &crate::session::config_dir().join("upload-resume"),
            &format!("{identity}/uid={}", login.uid()), original_connid, ops)
        {
            Ok(pending) => pending,
            Err(error) => {
                // A single damaged recovery record must not block connecting:
                // conservatively keep the original connection identity, the
                // same way a corrupt record refuses migration in the journal.
                eprintln!("上传恢复记录检查失败，保守等待迁移：{error}");
                true
            }
        };
        let account = login.account.clone();
        let mut shared = account.sync_channel.lock().map_err(|_| "账号同步会话锁不可用")?;
        if shared.generation > login.generation {
            return Err("账号认证已更新，请使用新会话重新连接".into());
        }
        // Creating the durable ID is part of account channel creation: two
        // first tasks must not publish different fallback IDs concurrently.
        let preferred_connid = account.connection_id(&login, original_connid)?;
        let connid = if pending_upload { original_connid } else { preferred_connid };
        let migration = (connid != preferred_connid).then(|| ConnectionMigration {
            identity:format!("{identity}/uid={}",login.uid()),connid,ops,checked:Mutex::new((None,false)) });
        if shared.generation < login.generation {
            for previous in shared.connections.values().filter_map(std::sync::Weak::upgrade) { previous.worker.retire(); }
            shared.connections.clear();
            shared.generation = login.generation;
        }
        shared.connections.retain(|_,channel| channel.strong_count() != 0);
        if let Some(previous) = shared.connections.get(&connid).and_then(std::sync::Weak::upgrade).filter(|channel| channel.worker.check().is_err()) {
            previous.worker.retire();
        }
        if let Some(channel) = shared.connections.get(&connid).and_then(std::sync::Weak::upgrade).filter(|channel| channel.worker.check().is_ok()) {
            let event = channel.add(&login, root.clone(), ops, wire_sync_mode(sync_mode), changes.clone())?;
            changes.adopt_connection(channel.connid)?;
            return Ok(Self { name_policy:Default::default(), policy_snapshot:None, login, server:channel.server.clone(),
                root, logical_identity, sync_mode, ctx:channel.ctx.clone(), connid:channel.connid, ops, trace:Default::default(), event, changes,
                versions:Default::default(), canonical:Default::default(), native_baselines:Default::default(), preview_grants:Default::default(),
                demand_mode:false, publication_uncertain:false, auth_rejected:Default::default(), migration });
        }
        let fixed = Context::fixed()?;
        let exchange = super::wire::KeyExchange::new()?;
        let signature = super::wire::sign("/sync/event/register", id.as_bytes())?;
        let mut headers: Vec<(String, String)> = vec![
            ("x-sessionid".into(), id),
            ("x-sign".into(), b64_encode(&fixed.encrypt(signature.as_bytes())?)),
            ("x-client".into(), b64_encode(&fixed.encrypt(&exchange.public_key)?)),
            ("x-connid".into(), connid.to_string()),
            ("x-ws-wire-format".into(), "protobuf".into()),
            ("x-event-mode".into(), "pull-v1".into()),
            ("x-session-mode".into(), "detached-v1".into()),
            ("x-client-version".into(), super::gateway::CLIENT_PROTOCOL_VERSION.into()),
        ];
        let legacy = changes.legacy_registration();
        if legacy { headers.retain(|(name, _)| !matches!(name.as_str(), "x-event-mode" | "x-session-mode")); }
        headers.extend(capabilities::identity_headers(&login.device_id, &capabilities::device_name(), &login.device_username));
        let target = &login.target;
        let connect = |headers: &[(String, String)]| WsClient::connect_with_verify(&target.host, target.port, target.https,
            "/sync/event/register", "", headers, TIMEOUT, login.verify);
        let mut ws = match connect(&headers) {
            Ok(ws) => ws,
            Err(WsError::HandshakeStatus(400 | 406 | 426 | 501)) if !legacy => {
                // Retry only a rejected handshake: no watch or mutation has
                // been installed. Authorization and TLS failures do not downgrade.
                headers.retain(|(name, _)| !matches!(name.as_str(), "x-event-mode" | "x-session-mode"));
                let ws = connect(&headers).map_err(|error| error.to_string())?;
                changes.use_legacy_registration();
                ws
            }
            Err(error) => return Err(error.to_string()),
        };
        let mut server = capabilities::ServerInfo::from_handshake(&ws);
        if changes.legacy_registration() {
            if let Some(settings) = server.settings.as_mut() { settings.event_pull = false; settings.detached_session = false; }
        }
        let peer = peer_key(&fixed, &read_binary(&mut ws)?)?;
        let ctx = Arc::new(exchange.finish(&peer)?);
        ws.send_binary(&ctx.encrypt(b"\x1a\x00")?).map_err(|e| e.to_string())?;
        handshake_reply(&ctx.decrypt(&read_binary(&mut ws)?)?)?;
        ws.send_binary(&ctx.encrypt(b"\x2a\x00")?).map_err(|e| e.to_string())?;
        if server.settings.as_ref().is_some_and(|settings| settings.token_keepalive) {
            enable_token_keepalive(&mut ws, &ctx, &login)?;
        }
        let mut watch = Vec::new();
        number(&mut watch,1,ops); blob(&mut watch,2,root.as_bytes()); blob(&mut watch,3,b"");
        number(&mut watch,4,login.info.uid as u64); number(&mut watch,5,wire_sync_mode(sync_mode)); blob(&mut watch,6,login.info.token.as_bytes());
        let mut ctl = Vec::new(); number(&mut ctl,1,1); blob(&mut ctl,4,&watch);
        let mut message = Vec::new(); blob(&mut message,6,&ctl);
        ws.send_binary(&ctx.encrypt(&message)?).map_err(|e| e.to_string())?;
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if Instant::now() >= deadline { return Err("添加监听响应超时".into()); }
            let plain = ctx.decrypt(&read_binary(&mut ws)?)?;
            changes.record(&plain, &root, ops)?;
            if watch_ack(&plain,1)? { break; }
            if let Some(pong) = heartbeat_reply(&plain)? { ws.send_binary(&ctx.encrypt(pong)?).map_err(|e| e.to_string())?; }
        }
        let worker = EventWorker::start(ws,ctx.clone(),root.clone(),ops,changes.clone())?;
        let channel = Arc::new(AccountChannel { worker, ctx:ctx.clone(), connid, server:server.clone(),
            next_lease:std::sync::atomic::AtomicU64::new(1) });
        shared.connections.insert(connid,Arc::downgrade(&channel));
        let event = EventLease::new(channel,ops,1);
        changes.adopt_connection(connid)?;
        Ok(Self { name_policy: Default::default(), policy_snapshot: None, login, server, root, logical_identity, sync_mode, ctx, connid, ops, trace: Default::default(), event, changes, versions:std::collections::HashMap::new(), canonical:Default::default(), native_baselines:Default::default(), preview_grants:Default::default(), demand_mode:false, publication_uncertain:false, auth_rejected:Default::default(), migration })
    }

    pub(crate) fn retire_connection(&mut self) {
        self.auth_rejected.store(true, Ordering::Release);
        self.event.retire();
    }

    fn renew_sync_session(&mut self) -> Result<(), String> {
        // A live socket with this connid would cause the new registration to be
        // rejected. Retire it before the authenticated session is replaced.
        self.retire_connection();
        self.event.channel.worker.retire();
        let login = self.login.account.reconnect(&self.login)
            .map_err(|e| format!("NAS 同步认证被拒绝（HTTP 401），重新认证失败：{e}"))?;
        let mut replacement = Self::connect_task(login, self.root.clone(), self.changes.clone(), self.sync_mode, self.logical_identity.clone())
            .map_err(|e| format!("NAS 认证已恢复，但同步连接恢复失败：{e}"))?;
        replacement.changes.rescan();
        replacement.demand_mode = self.demand_mode;
        replacement.publication_uncertain = self.publication_uncertain;
        replacement.native_baselines = std::mem::take(&mut self.native_baselines);
        replacement.set_name_policy_source(self.name_policy.clone());
        replacement.policy_snapshot = self.policy_snapshot;
        *self = replacement;
        Ok(())
    }

    pub(crate) fn needs_reconnect(&self) -> bool {
        self.auth_rejected.load(Ordering::Acquire) || self.event.check().is_err() || self.migration.as_ref().is_some_and(ConnectionMigration::ready)
    }

    fn request(&mut self, endpoint: super::gateway::Endpoint, method: &str, path: &str,
        body: Vec<u8>, extras: &[(&str,String)], limit: u64) -> Result<Response, String> {
        self.request_classified(endpoint, method, path, body, extras, limit).map_err(RequestFailure::detail)
    }

    fn request_classified(&mut self, endpoint: super::gateway::Endpoint, method: &str, path: &str,
        body: Vec<u8>, extras: &[(&str,String)], limit: u64) -> Result<Response, RequestFailure> {
        with_auth_retry_classified(|refresh| {
            if refresh { self.renew_sync_session().map_err(RequestFailure::BeforeSend)?; }
            let headers = self.headers(endpoint, path, body.len() as u64, extras).map_err(RequestFailure::BeforeSend)?;
            let response = crate::proto::http::request_with_limit(method,&format!("{}{}",self.login.target.http_base(),endpoint.path()),
                &headers,Some(body.clone()),Duration::from_secs(60),limit,self.login.verify)
                .map_err(|e| {
                    let message = format!("{}: {e}", endpoint.path());
                    if e.kind == crate::proto::http::HttpErrorKind::BeforeSend { RequestFailure::BeforeSend(message) }
                    else { RequestFailure::Uncertain(message) }
                })?;
            self.auth_rejected.store(response.status == 401, Ordering::Release);
            Ok((response.status, response))
        })
    }

    fn post_upload(&mut self, path: &str, body: &mut std::fs::File, size: u64,
        extras: &[(&str, String)], complete: &std::cell::Cell<crate::proto::http::SendEvidence>, offset: u64)
        -> Result<ureq::http::Response<ureq::Body>, String> {
        use crate::proto::http::SendEvidence;
        use super::gateway::Endpoint;
        with_auth_retry(|refresh| {
            if refresh { self.renew_sync_session()?; }
            complete.set(SendEvidence::NotSent);
            crate::traffic::upload_start(size);
            let headers = self.headers(Endpoint::GenApply, path, size, extras)?;
            let response = crate::proto::http::post_file_at_tracked(
                &format!("{}{}",self.login.target.http_base(),Endpoint::GenApply.path()),
                &headers,body,self.login.verify,Some(complete),offset,
            ).map_err(|e| format!("{}: {e}",Endpoint::GenApply.path()))?;
            self.auth_rejected.store(response.status().as_u16() == 401, Ordering::Release);
            // A rejected body is known not to have been published, even if read in full.
            if response.status().as_u16() == 401 { complete.set(SendEvidence::NotSent); }
            Ok((response.status().as_u16(),response))
        })
    }

    fn headers(&mut self, endpoint: super::gateway::Endpoint, path: &str, size: u64,
        extras: &[(&str,String)]) -> Result<Vec<(String,String)>, String> {
        self.event.check()?;
        signed_headers(&self.scope(), endpoint, path, size, extras)
    }
    /// The identity of this connection, for requests sent outside this value.
    fn scope(&self) -> RequestScope {
        RequestScope {
            ctx: self.ctx.clone(), connid: self.connid, ops: self.ops, uid: self.login.info.uid,
            token: self.login.info.token.clone(), sync_mode: self.sync_mode, root: self.root.clone(),
            target: self.login.target.clone(), verify: self.login.verify,
            native_server: self.server.version.is_some_and(|version| version >= [0, 20, 16]),
            demand_mode: self.demand_mode,
            trace: self.trace.clone(), rejected: self.auth_rejected.clone(),
            released: self.event.released.clone(), stop: self.event.channel.worker.stop.clone(),
            error: self.event.channel.worker.error.clone(),
        }
    }
    /// Stamp already listed files, `signature_concurrency()` at a time, each
    /// on an independent scope of this connection. Results keep the order of
    /// `files`. An error ends the batch: nothing keeps running after return.
    pub(crate) fn stamp_many(&mut self, files: &[(String, RemoteFile)]) -> Result<Vec<Result<RemoteEntry, String>>, String> {
        type Outcome = Option<Result<RemoteEntry, String>>;
        let scope = self.scope();
        let results: Vec<Mutex<Outcome>> = files.iter().map(|_| Mutex::new(None)).collect();
        let learned: Vec<Mutex<streaming::SignatureCaches>> =
            (0..signature_concurrency().min(files.len())).map(|_| Mutex::new(Default::default())).collect();
        let next = std::sync::atomic::AtomicUsize::new(0);
        let paused = AtomicBool::new(false);
        let cancel = crate::traffic::cancel_flag();
        // A read-only snapshot of what the main connection already knows: the
        // workers consult it before every request so a batch reuses verified
        // versions and fingerprints instead of re-asking the NAS.
        let shared: Arc<streaming::SignatureCaches> = Arc::new(streaming::SignatureCaches {
            versions: self.versions.clone(),
            canonical: self.canonical.clone(),
        });
        std::thread::scope(|window| {
            for learned in &learned {
                // A thread the system refuses is replaced by this one.
                if std::thread::Builder::new().name("signature".into()).spawn_scoped(window, ||
                    signature_window(&scope, files, &results, &next, &paused, cancel.clone(), learned, &shared)).is_err()
                { signature_window(&scope, files, &results, &next, &paused, cancel.clone(), learned, &shared); }
            }
        });
        // Merge only the increments the threads learned: the merge below must
        // never overwrite a newer value another path installed meanwhile.
        for learned in &learned {
            let learned = std::mem::take(&mut *learned.lock().unwrap());
            for (path, version) in learned.versions {
                self.versions.entry(path).or_insert(version);
            }
            for (path, fingerprint) in learned.canonical {
                self.canonical.entry(path).or_insert(fingerprint);
            }
        }
        if paused.load(Ordering::Relaxed) { return Err("同步已暂停，恢复后重新核验".into()); }
        // The first rejected request short-circuits the batch. Renew exactly
        // once through the serial bound, rebuild the scope and retry only the
        // unfinished and rejected entries; persistent refusals fail for good.
        if scope.rejected.load(Ordering::Acquire) {
            self.renew_sync_session()?;
            let retry_scope = self.scope();
            let retry: Vec<(usize, &RemoteFile)> = results.iter().enumerate()
                .filter(|(_, result)| result.lock().unwrap().as_ref()
                    .is_none_or(|outcome| outcome.is_err()))
                .filter_map(|(index, result)| {
                    // Only entries this batch refused or never reached retry.
                    let retryable = result.lock().unwrap().as_ref()
                        .is_none_or(|outcome| outcome.as_ref().err().is_some_and(|e| e.contains("401")));
                    retryable.then(|| (index, &files[index].1))
                })
                .collect();
            let mut learned_retry = streaming::SignatureCaches::default();
            for (index, file) in retry {
                let path = format!("{}/{}", self.root, files[index].0);
                *results[index].lock().unwrap() =
                    Some(retry_scope.stamp_listed(&path, file, &mut learned_retry));
            }
            for (path, version) in learned_retry.versions {
                self.versions.entry(path).or_insert(version);
            }
            for (path, fingerprint) in learned_retry.canonical {
                self.canonical.entry(path).or_insert(fingerprint);
            }
        }
        Ok(results.into_iter().map(|result| {
            let mut result = result.into_inner().unwrap().unwrap_or_else(|| Err("签名请求未完成".into()));
            if let Ok(entry) = &mut result {
                // Both content caches use the absolute NAS request path.
                let path = format!("{}/{}", self.root, entry.path);
                if let Err(error) = self.finish_stamp(&path, entry, &self.canonical) { result = Err(error); }
            }
            result
        }).collect())
    }

    pub fn root(&self) -> &str { &self.root }
    #[cfg(test)]
    pub(crate) fn connection_for_test(&self) -> u64 { self.connid }
    #[cfg(test)]
    pub(crate) fn local_journal_for_test(&self) -> Result<local_changes::Journal,String> { self.local_journal() }
    /// Decrypted frames the event channel delivered while this lease was held.
    #[cfg(test)]
    pub(crate) fn observed_event_frames_for_test(&self) -> Vec<Vec<u8>> { self.event.observed.lock().unwrap().clone() }
    pub(crate) fn server_info(&self) -> &capabilities::ServerInfo { &self.server }
    pub(crate) fn transfer_identity(&self) -> String { format!("{}/uid={}", self.identity(), self.login.info.uid) }
    pub fn identity(&self) -> String { self.logical_identity.clone().unwrap_or_else(|| format!("{}://{}:{}/{}",if self.login.target.https {"https"}else{"http"},self.login.target.host,self.login.target.port,self.root)) }

    pub fn list_at(&mut self, path: &str) -> Result<Vec<RemoteFile>, String> {
        self.event.check()?;
        if path != self.root { self.user_path(path)?; }
        let mut files = self.login.list(path)?;
        files.retain(|f| !is_publication_artifact(&f.name));
        Ok(files)
    }

    pub fn list(&mut self) -> Result<Vec<RemoteFile>, String> {
        self.list_at(&self.root.clone())
    }

    fn user_path(&self, path: &str) -> Result<(), String> { user_path(&self.root, path) }

    pub fn check_names(&mut self, path: &str) -> Result<(), String> {
        self.check_names_at(path, self.name_policy_snapshot())
    }

    /// Read all sibling names on the route to the target, without filters or
    /// file signatures. Check each component before descending into it.
    fn check_names_at(&mut self, path: &str, policy: NamePolicySnapshot) -> Result<(), String> {
        self.user_path(path)?;
        if !policy.enabled { return Ok(()); }
        let mut parent = self.root.clone();
        for component in path[self.root.len()+1..].split('/') {
            let names = self.login.list(&parent)?.into_iter()
                .filter(|file| !is_publication_artifact(&file.name))
                .map(|file| (file.name, file.is_dir));
            crate::sync::path_rules::NameIndex::new(names).check(component)?;
            parent.push('/');
            parent.push_str(component);
        }
        Ok(())
    }

    fn admit_user_mutation(&mut self, path: &str, policy: NamePolicySnapshot) -> Result<(), String> {
        self.check_names_at(path, policy)?;
        self.name_policy.admit(policy, PolicyRequirement::Core)
            .map_err(|error| error.to_string())?
            .consume();
        Ok(())
    }

    pub fn travel(&mut self) -> Result<(), String> {
        let root = self.root.clone();
        let response = self.request(super::gateway::Endpoint::Travel,"POST",&root,
            super::gateway::TravelRequest::default_shallow().encode(),
            &[("x-travel-type","shallow".into()),("x-check-acl","false".into())],1024*1024)?;
        if response.status != 200 { return Err(format!("目录遍历失败：HTTP {}",response.status)); }
        let plain = self.ctx.decrypt(&response.body)?;
        let fields = Fields::parse(&plain)?;
        let dir = Fields::parse(fields.bytes(2)?.ok_or("遍历响应不是目录根")?)?;
        let path = dir.bytes(1)?.ok_or("遍历响应缺少根路径")?;
        if path != self.root.as_bytes() { return Err("遍历响应根路径不符".into()); }
        Ok(())
    }

    pub fn download(&mut self, path: &str) -> Result<Vec<u8>, String> {
        Ok(self.download_delta(path,None)?.bytes)
    }

    pub fn upload_new(&mut self, path: &str, content: &[u8], mtime: u64) -> Result<(), String> {
        self.upload_bytes(path,content,mtime,None).map(|_| ())
    }

    // Slice-based compatibility operations for the small diagnostics and tests.
    pub fn download_delta(&mut self, path: &str, basis: Option<&[u8]>) -> Result<super::remote::Transfer,String> {
        let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
        let basis_path = temp.path().join("basis");
        if let Some(bytes) = basis { std::fs::write(&basis_path, bytes).map_err(|e| e.to_string())?; }
        let target = temp.path().join("output");
        let size = self.listed_file(path)?.size;
        if size > MAX_FILE_BYTES { return Err("内存读取请改用文件流式传输".into()); }
        let stats = self.download_to(path, basis.map(|_| basis_path.as_path()), &target)?;
        Ok(super::remote::Transfer {bytes:std::fs::read(target).map_err(|e|e.to_string())?,wire_bytes:stats.wire_bytes,delta:stats.delta})
    }

    pub fn upload_update(&mut self,path:&str,content:&[u8],mtime:u64,expected:&super::remote::RemoteEntry) -> Result<super::remote::TransferStats,String> {
        self.upload_bytes(path,content,mtime,Some(expected))
    }

    pub(super) fn upload_bytes(&mut self,path:&str,content:&[u8],mtime:u64,expected:Option<&super::remote::RemoteEntry>) -> Result<super::remote::TransferStats,String> {
        use std::io::Write;
        let mut source = tempfile::NamedTempFile::new().map_err(|e|e.to_string())?;
        source.write_all(content).map_err(|e|e.to_string())?;
        self.upload_from(path,source.path(),mtime,expected)
    }

    pub fn mkdir(&mut self,path:&str) -> Result<(),String> {
        self.mkdir_with_policy(path, false)
    }

    pub(super) fn mkdir_new(&mut self, path: &str) -> Result<(), String> {
        self.mkdir_with_policy(path, true)
    }

    fn mkdir_with_policy(&mut self, path: &str, no_replace: bool) -> Result<(), String> {
        self.user_path(path)?;
        let policy = self.name_policy_snapshot();
        self.check_names_at(path, policy)?;
        self.with_publication_lock(path, |client| client.mkdir_locked(path, policy, no_replace))
    }

    fn mkdir_locked(&mut self, path: &str, policy: NamePolicySnapshot, no_replace: bool) -> Result<(), String> {
        let (parent,name) = path.rsplit_once('/').ok_or("目录缺少父路径")?;
        let entries = self.list_at(parent)?;
        let existing = entries.iter().find(|file| file.name == name);
        if no_replace && existing.is_some() { return Err("NAS 目标已存在".into()); }
        if existing.is_some_and(|file| !file.is_dir) { return Err("目标已是文件".into()); }
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        self.admit_user_mutation(path, policy)?;
        if existing.is_some() { return Ok(()); }
        self.publication_uncertain = true;
        let result = self.request(super::gateway::Endpoint::GenDir,"GET",path,Vec::new(),&[],4096);
        if let Ok(response) = &result {
            if (400..500).contains(&response.status) {
                self.publication_uncertain = false;
                return Err(format!("创建远端目录失败：HTTP {}", response.status));
            }
        }
        if no_replace && !result.as_ref().is_ok_and(|response| (200..300).contains(&response.status)) {
            return Err("创建目录的结果待核实，保留原 NAS 路径".into());
        }
        let verified = crate::traffic::finish_cleanup(|| self.list_at(parent))?
            .iter().any(|f| f.name == name && f.is_dir);
        if !verified { return Err(result.err().unwrap_or_else(|| "目录创建后核验失败".into())); }
        self.publication_uncertain = false;
        Ok(())
    }

    pub fn remove(&mut self,path:&str,expected:&super::remote::RemoteEntry) -> Result<(),String> {
        self.user_path(path)?;
        let policy = self.name_policy_snapshot();
        self.check_names_at(path, policy)?;
        self.with_publication_lock(path, |client| client.remove_locked(path, expected, policy))
    }

    fn remove_locked(&mut self, path: &str, expected: &super::remote::RemoteEntry, policy: NamePolicySnapshot) -> Result<(), String> {
        if expected.is_dir {return self.remove_empty_directory(path, expected, policy);}
        if self.file_stamp(path,expected.size)? != *expected {return Err("删除前远端已修改，保留冲突内容".into());}
        let mut extras=vec![("x-base-version",expected.version.to_string())];
        if expected.server_revision.is_some() {
            extras.extend(self.verified_native_base(path, expected)?.headers());
            extras.push(("x-sync-conflict-mode", "base-v1".into()));
            if self.file_stamp(path, expected.size)? != *expected { return Err("删除基线核验后远端已修改，保留冲突内容".into()); }
        }
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        self.admit_user_mutation(path, policy)?;
        self.publication_uncertain = true;
        let result = self.request(super::gateway::Endpoint::Delete,"DELETE",path,Vec::new(),&extras,4096);
        if let Ok(response) = &result {
            if (400..500).contains(&response.status) {
                self.publication_uncertain = false;
                return Err(format!("删除被拒绝：HTTP {}", response.status));
            }
        }
        let (parent,name) = path.rsplit_once('/').ok_or("文件缺少父路径")?;
        if crate::traffic::finish_cleanup(|| self.list_at(parent))?.iter().any(|f|f.name==name) {
            return Err(result.err().unwrap_or_else(|| "删除后目标仍存在".into()));
        }
        self.publication_uncertain = false;
        Ok(())
    }

    /// Only for the invocation-owned acceptance root, after all its writers stop.
    pub(crate) fn cleanup_acceptance_root(&mut self,path:&str)->Result<(),String>{
        let relative=path.strip_prefix(&format!("{}/",self.root)).ok_or("验收目录不在注册根中")?;
        let id=relative.strip_prefix("sync-acceptance-").ok_or("不是验收创建的目录")?;
        if relative.contains('/')||id.len()!=36||!id.chars().all(|c|c.is_ascii_hexdigit()||c=='-'){return Err("验收目录标识无效".into());}
        let r=self.request(super::gateway::Endpoint::Delete,"DELETE",path,Vec::new(),&[],4096)?;
        if r.status!=200{return Err(format!("验收目录清理失败：HTTP {}",r.status));}Ok(())
    }

    /// Deletes only the unique self-test path created by this invocation.
    pub fn self_test(&mut self) -> Result<usize, String> {
        let path = format!("{}/sync-probe-{}.txt",self.root,uuid()?);
        let content = format!("FNSync Rust protocol witness\n中文内容\n{}\n",uuid()?).into_bytes();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(|_| "系统时间错误")?.as_secs();
        self.upload_new(&path,&content,now).map_err(|error| format!("{error}；自检路径 {path}（若提交响应丢失，请检查该路径）"))?;
        let bytes = self.download(&path).map_err(|e|format!("{e}；请检查自检路径 {path}"))?;
        if bytes != content {return Err(format!("测试文件回读不一致，保留 {path}"));}
        let expected = self.file_stamp(&path,content.len() as u64)?;
        if expected.fingerprint != super::remote::digest(&super::delta::signature(&content,1024)) {
            return Err(format!("测试文件已被更改，保留 {path}"));
        }
        self.remove(&path,&expected).map_err(|e|format!("{e}；请检查自检路径 {path}"))?;
        Ok(content.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authentication_retry_is_bounded_and_requires_an_explicit_401() {
        for (statuses, expected_calls) in [(vec![401, 200], 2), (vec![401, 401], 2), (vec![500], 1), (vec![403], 1)] {
            let mut calls = 0;
            let status = with_auth_retry(|refresh| {
                assert_eq!(refresh, calls == 1);
                let status = statuses[calls];
                calls += 1;
                Ok((status, status))
            }).unwrap();
            assert_eq!(calls, expected_calls);
            assert_eq!(status, *statuses.last().unwrap());
        }
        let mut calls = 0;
        let error = with_auth_retry::<()>(|_| {
            calls += 1;
            Err("ambiguous transport failure".into())
        }).unwrap_err();
        assert_eq!(calls, 1);
        assert!(error.contains("ambiguous"));
    }
    use crate::proto::fnos_ws::b64_decode;

    fn response(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Response {
        Response { status, headers: headers.iter().map(|(k,v)| (k.to_string(), v.to_string())).collect(), body: body.to_vec() }
    }

    // Catches substituting the login token for the encoded path or resetting
    // the counter before HTTP after the three event messages.
    #[test]
    fn data_auth_binds_encoded_path_and_shares_event_counter() {
        let ctx = Context::new(&[7;32]).unwrap();
        for message in [b"\x1a\x00", b"\x2a\x00", b"\x32\x00"] { ctx.encrypt(message).unwrap(); }
        let auth = authorization(&ctx, "/root/a", 0x0102030405060708, 0x1122).unwrap();
        let envelope = b64_decode(auth.strip_prefix("Bearer ").unwrap()).unwrap();
        assert_eq!(&envelope[..12], &[0,0,0,0,3,0,0,0,0,0,0,0]);
        assert_eq!(ctx.decrypt(&envelope).unwrap(), b"\x01\x02\x03\x04\x05\x06\x07\x08\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x11\x22L3Jvb3QvYQ==");
    }

    #[test]
    fn handshake_requires_a_nonempty_nasid_and_valid_protobuf() {
        assert!(handshake_reply(b"\x22\x05\x0a\x03nas").is_ok());
        for invalid in [&b"\x22\x00"[..], &b"\x1a\x00"[..], &b"\x22\x05\x0a\x03na"[..], &[0xff;11][..]] {
            assert!(handshake_reply(invalid).is_err());
        }
    }

    #[test]
    fn fixed_width_fields_cannot_impersonate_handshake_or_watch_messages() {
        assert!(handshake_reply(b"\x21\x0a\x06abcdef").is_err());
        assert!(watch_ack(b"\x31\x08\x01\x2a\x00\x38\x00\x40\x00",1).is_err());
        assert!(watch_ack(b"\x32\x06\x08\x01\x2a\x00\x22\x00",1).is_err());
    }

    #[test]
    fn watch_success_requires_matching_request_and_response_action() {
        assert_eq!(watch_ack(b"\x32\x04\x08\x01\x2a\x00", 1).unwrap(), true);
        assert_eq!(watch_ack(b"\x32\x06\x08\x01\x2a\x02\x0a\x00", 1).unwrap(), true);
        assert_eq!(watch_ack(b"\x32\x04\x08\x02\x2a\x00", 1).unwrap(), false);
        assert!(watch_ack(b"\x32\x02\x08\x01", 1).is_err());
        assert!(watch_ack(b"\x32\x06\x08\x01\x2a\x04", 1).is_err());
        // Permission denial is an empty error variant, never a success.
        assert!(watch_ack(b"\x32\x08\x08\x01\x2a\x04\x0a\x02\x12\x00", 1).is_err());
        // String variant is Error, not a connection id.
        assert!(watch_ack(b"\x32\x0b\x08\x01\x2a\x07\x0a\x05\x0a\x03bad", 1).is_err());
    }

    #[test]
    fn paths_cannot_escape_the_registered_root() {
        assert!(checked_path("/root", "/root/中文.txt").is_ok());
        for path in ["/root2/a", "/root/../a", "/root/a/./b", "/root//a", "/root", "root/a", "/root/a\0b"] {
            assert!(checked_path("/root", path).is_err(), "accepted {path:?}");
        }
        assert!(checked_path("/root/../other", "/root/../other/a").is_err());
    }

    #[test]
    fn full_upload_requires_explicit_false_and_valid_generation() {
        assert_eq!(upload_generation(&response(200, &[("x-need-rsync","false"),("x-path-generation","12")], b"")).unwrap(),12);
        for headers in [vec![], vec![("x-need-rsync","true")], vec![("x-need-rsync","false")], vec![("x-need-rsync","false"),("x-path-generation","bad")]] {
            assert!(upload_generation(&response(200, &headers, b"")).is_err());
        }
    }

    #[test]
    fn server_key_requires_authentication_and_a_32_byte_public_key() {
        let ctx = Context::new(&[7;32]).unwrap();
        let encrypted = ctx.encrypt(&[9;32]).unwrap();
        let mut frame = b"\x12\x3e\x0a\x3c".to_vec();
        frame.extend(encrypted);
        assert_eq!(peer_key(&ctx, &frame).unwrap(), [9;32]);
        *frame.last_mut().unwrap() ^= 1;
        assert!(peer_key(&ctx, &frame).is_err());
        assert!(peer_key(&ctx, b"\x12\x00").is_err());
    }

    #[test]
    fn application_ping_is_answered_with_application_pong() {
        assert_eq!(heartbeat_reply(b"\x42\x00").unwrap(), Some(&b"\x4a\x00"[..]));
        assert_eq!(heartbeat_reply(b"\x4a\x00").unwrap(), None);
        assert!(heartbeat_reply(b"\x42\x01").is_err());
    }

    #[test]
    fn listing_preserves_invalid_windows_backslash_for_name_protection() {
        let files = parse_files(&serde_json::json!([
            {"name":"bad\\name.txt","size":7,"dir":0},
            {"name":"ordinary.txt","size":4,"dir":0}
        ])).unwrap();
        assert_eq!(files[0].name, "bad\\name.txt");
        let names = crate::sync::path_rules::NameIndex::new(files.iter().map(|f| (f.name.clone(), f.is_dir)));
        assert!(names.blocked("bad\\name.txt"));
        assert!(!names.blocked("ordinary.txt"));
        assert!(checked_path("/root", "/root/bad\\name.txt").is_err());
    }

    #[test]
    fn metadata_and_upload_guard_refuse_existing_files_and_directories() {
        let files = parse_files(&serde_json::json!([
            {"name":"中文.txt","size":3,"dir":0}, {"name":"sub","dir":1}
        ])).unwrap();
        assert_eq!(files[0].size,3);
        assert!(files[1].is_dir);
        assert!(require_new(&files,"中文.txt").is_err());
        assert!(require_new(&files,"sub").is_err());
        assert!(require_new(&files,"new.txt").is_ok());
        for bad in [serde_json::json!([{"name":"a"}]),serde_json::json!([{"name":"../a","size":3,"dir":0}]), serde_json::json!({})] {
            assert!(parse_files(&bad).is_err());
        }
    }

    #[test]
    fn listing_skips_only_a_component_over_the_linux_filename_limit() {
        let long = "x".repeat(256);
        let files = parse_files(&serde_json::json!([
            {"name":"keep.txt","size":3,"dir":0},
            {"name":long,"size":9,"dir":0},
            {"name":"keep-dir","dir":1}
        ])).unwrap();
        assert_eq!(files.iter().map(|file| file.name.as_str()).collect::<Vec<_>>(), ["keep.txt", "keep-dir"]);
    }

    #[test]
    fn event_worker_drop_interrupts_a_read_blocked_inside_the_transport() {
        use std::io::{Read,Write};
        use std::net::{TcpStream,TcpListener,Shutdown};
        struct BlockingTransport { socket:TcpStream, ready:std::sync::mpsc::Sender<()> }
        impl Read for BlockingTransport {
            fn read(&mut self, bytes:&mut [u8]) -> std::io::Result<usize> {
                let _ = self.ready.send(());
                self.socket.read(bytes)
            }
        }
        impl Write for BlockingTransport {
            fn write(&mut self, bytes:&[u8]) -> std::io::Result<usize> { self.socket.write(bytes) }
            fn flush(&mut self) -> std::io::Result<()> { self.socket.flush() }
        }
        impl crate::proto::ws::Stream for BlockingTransport {
            // Model an inner transport loop that does not return on the outer
            // timeout. Only an independent socket shutdown can interrupt it.
            fn set_timeouts(&self,_:Option<Duration>) -> std::io::Result<()> { Ok(()) }
            fn shutdown_handle(&self) -> std::io::Result<TcpStream> { self.socket.try_clone() }
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (_peer,_) = listener.accept().unwrap();
        let force_close = socket.try_clone().unwrap();
        let (ready_tx,ready_rx) = std::sync::mpsc::channel();
        let ws = crate::proto::ws::test_client(Box::new(BlockingTransport { socket, ready:ready_tx }));
        let worker = EventWorker::start(ws,Arc::new(Context::new(&[7;32]).unwrap()),"/root".into(),1,ChangeHints::default()).unwrap();
        ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (done_tx,done_rx) = std::sync::mpsc::channel();
        let dropper = std::thread::spawn(move || { drop(worker); let _ = done_tx.send(()); });
        let finished = done_rx.recv_timeout(Duration::from_millis(200)).is_ok();
        // Always release a broken implementation before asserting, so red
        // cannot hang the test harness.
        let _ = force_close.shutdown(Shutdown::Both);
        dropper.join().unwrap();
        assert!(finished,"worker shutdown waited for a transport read");
    }
}

#[cfg(test)]
mod preview_compatibility {
    use super::*;
    #[test]
    fn authorized_nas_range_compatibility() {
        let Ok(host) = std::env::var("FNSYNC_RANGE_TEST_HOST") else {
            return;
        };
        let root = std::env::var("FNSYNC_RANGE_TEST_ROOT").unwrap();
        let credentials = std::env::var("FNSYNC_RANGE_TEST_CREDENTIALS").unwrap();
        let target = Target {
            host,
            port: 5667,
            https: true,
        };
        let login = || LoginSession::login(target.clone(), std::path::Path::new(&credentials));
        let mut parent = SyncClient::connect(login().unwrap(), root.clone()).unwrap();
        let isolated = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        parent.mkdir(&isolated).unwrap();
        let result = (|| -> Result<(), String> {
            let mut client = SyncClient::connect(login()?, isolated.clone())?;
            let info = client
                .login
                .directory_read("appcgi.sysinfo.getTrimVersion", serde_json::json!({}))?;
            if let Some(version) = info
                .extra
                .get("trimVersion")
                .or_else(|| info.data.as_ref()?.get("trimVersion"))
                .and_then(|v| v.as_str())
            {
                if version.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
                    println!("fnOS {version}");
                }
            }
            let path = format!("{isolated}/sample.bin");
            let original: Vec<u8> = (0..786432).map(|i| (i % 251) as u8).collect();
            client.upload_new(&path, &original, 123456)?;
            let entry = client.file_stamp(&path, original.len() as u64)?;
            for offset in [0usize, 262144, original.len() - 4096] {
                let data = client
                    .read_range(&path, &entry, offset as u64, 4096)
                    .map_err(|e| format!("{e:?}"))?;
                if data != original[offset..offset + 4096] {
                    return Err("range mismatch".into());
                }
            }
            let mut replacement = original.clone();
            replacement[20] ^= 1;
            client.upload_bytes(&path, &replacement, 123456, Some(&entry))?;
            if client.read_range(&path, &entry, 0, 4096)
                != Err(super::super::remote::RangeError::Changed)
            {
                return Err("same-size replacement must invalidate the old version".into());
            }
            Ok(())
        })();
        parent.cleanup_acceptance_root(&isolated).unwrap();
        assert!(!parent
            .list()
            .unwrap()
            .iter()
            .any(|f| isolated == format!("{root}/{}", f.name)));
        result.unwrap();
        println!("NAS range compatibility verified: three 4096-byte reads, same-size overwrite rejected, cleanup verified");
    }
}
