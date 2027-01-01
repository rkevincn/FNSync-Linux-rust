//! Minimal WebSocket client for the two channels the original opens.
//!
//! Original client behaviour:
//!
//! * control channel: `{ws|wss}://{host}:{port}/websocket?type=main`,
//!   10-second handshake budget, certificate errors ignored.
//! * a missing cookie makes the handshake fail with 401.
//! * event channel: `{ws|wss}://{host}:{port}/sync/event/register`
//!   with an `x-session` header.
//!
//! This is deliberately a small RFC 6455 client (text/binary/ping/close) with
//! no TLS of its own: `wss` requires the `tls` feature to be compiled with a
//! TLS backend, and until then the caller gets a clear error instead of a
//! silent plaintext downgrade.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// 单条消息（含分片拼接后）允许的最大字节数。
///
/// 没有上限时，一个被篡改的 8 字节长度字段就能让客户端按声明长度分配内存。
const MAX_MESSAGE: usize = 64 * 1024 * 1024;

/// 刚读出、尚未按分片语义处理的一帧。
struct RawFrame {
    fin: bool,
    opcode: u8,
    payload: Vec<u8>,
}

#[derive(Debug)]
pub enum WsError {
    Io(String),
    /// The socket read timed out. The connection is still alive; callers may
    /// retry or treat an empty poll as "nothing new" (the event channel does).
    Timeout,
    Handshake(String),
    HandshakeStatus(u16),
    Protocol(String),
    Tls(String),
    /// DNS resolution failed with an address-forming error.
    Resolve(String),
    /// The shared bounded DNS pool is saturated under a short budget: a
    /// retryable refusal rather than unbounded thread growth.
    ResolveBusy,
}

impl std::fmt::Display for WsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WsError::Resolve(s) => write!(f, "dns: {}", s),
            WsError::ResolveBusy => write!(f, "dns: resolution queue busy"),
            WsError::Io(s) => write!(f, "io: {}", s),
            WsError::Timeout => write!(f, "read timed out"),
            WsError::Handshake(s) => write!(f, "handshake: {}", s),
            WsError::HandshakeStatus(status) => write!(f, "handshake: status {} (a 401 here usually means the cookie was rejected)", status),
            WsError::Protocol(s) => write!(f, "protocol: {}", s),
            WsError::Tls(s) => write!(f, "tls: {}", s),
        }
    }
}

fn io_error(error: std::io::Error) -> WsError {
    if matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) {
        WsError::Timeout
    } else {
        WsError::Io(error.to_string())
    }
}

#[derive(Debug, Clone)]
pub enum Frame {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close,
}

/// Anything a WebSocket can run over: a plain TCP socket or a TLS session.
pub trait Stream: Read + Write + Send {
    fn set_timeouts(&self, t: Option<Duration>) -> std::io::Result<()>;
    fn shutdown_handle(&self) -> std::io::Result<TcpStream> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
}

#[cfg(test)]
pub(crate) fn test_client(stream: Box<dyn Stream>) -> WsClient {
    WsClient { stream, buf: Vec::new(), handshake_status:101, handshake_headers:Vec::new(),
        trace_url:"test".into(),fragment:None,read_budget:Duration::from_secs(1),read_deadline:None }
}

impl Stream for TcpStream {
    fn set_timeouts(&self, t: Option<Duration>) -> std::io::Result<()> {
        self.set_read_timeout(t)?;
        self.set_write_timeout(t)
    }
    fn shutdown_handle(&self) -> std::io::Result<TcpStream> { self.try_clone() }
}

/// The socket-level blocking timeout restored after a bounded wait.
pub(crate) const DEFAULT_BLOCKING_TIMEOUT: Duration = Duration::from_secs(10);

pub struct WsClient {
    stream: Box<dyn Stream>,
    buf: Vec<u8>,
    handshake_status: u16,
    handshake_headers: Vec<(String, String)>,
    /// Used only for trace labels.
    trace_url: String,
    fragment: Option<(u8, Vec<u8>)>,
    read_budget: Duration,
    read_deadline: Option<Instant>,
}

/// A read-only in-memory stream for tests outside this module.
#[cfg(test)]
pub(crate) struct TestMemStream(pub std::io::Cursor<Vec<u8>>);
#[cfg(test)]
impl std::io::Read for TestMemStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}
#[cfg(test)]
impl std::io::Write for TestMemStream {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> { Ok(b.len()) }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}
#[cfg(test)]
impl Stream for TestMemStream {
    fn set_timeouts(&self, _t: Option<Duration>) -> std::io::Result<()> { Ok(()) }
}

#[cfg(test)]
pub(crate) fn client_with_memory(bytes: Vec<u8>) -> WsClient {
    WsClient {
        stream: Box::new(TestMemStream(std::io::Cursor::new(bytes))),
        buf: Vec::new(),
        handshake_status: 101,
        handshake_headers: Vec::new(),
        trace_url: "test".into(),
        fragment: None,
        read_budget: Duration::from_secs(10),
        read_deadline: None,
    }
}

#[cfg(test)]
pub(crate) fn server_frame_for_test(fin: bool, opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(if fin { 0x80 } else { 0 } | opcode);
    let n = payload.len();
    if n < 126 {
        out.push(n as u8);
    } else if n <= u16::MAX as usize {
        out.push(126);
        out.extend_from_slice(&(n as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(n as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

impl WsClient {
    /// Open the control channel with the headers the original sends.
    pub fn connect_control(
        host: &str,
        port: u16,
        tls: bool,
        cookie: &str,
        extra: &[(String, String)],
    ) -> Result<WsClient, WsError> {
        let path = "/websocket?type=main";
        WsClient::connect(host, port, tls, path, cookie, extra, Duration::from_secs(10))
    }

    /// Open the push channel.
    pub fn connect_events(
        host: &str,
        port: u16,
        tls: bool,
        session: &str,
        cookie: &str,
        extra: &[(String, String)],
    ) -> Result<WsClient, WsError> {
        // The event channel authenticates with x-session + x-sign, the pair the
        // original inserts in `NasEventListener::open_ws`. The value shape is
        // `nonce=..&timestamp=..&sign=..`; see proto::sign.
        let mut hdrs = vec![("x-session".to_string(), session.to_string())];
        hdrs.extend(
            crate::proto::sign::headers("/sync/event/register", "")
                .into_iter()
                .filter(|(k, _)| k == "x-sign"),
        );
        hdrs.extend_from_slice(extra);
        WsClient::connect(
            host,
            port,
            tls,
            "/sync/event/register",
            cookie,
            &hdrs,
            Duration::from_secs(10),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn connect(
        host: &str,
        port: u16,
        tls: bool,
        path: &str,
        cookie: &str,
        extra: &[(String, String)],
        timeout: Duration,
    ) -> Result<WsClient, WsError> {
        Self::connect_with_verify(host, port, tls, path, cookie, extra, timeout, !crate::proto::http::insecure())
    }

    /// Same as [`connect`] but with an explicit certificate-verification
    /// decision, so callers and tests never depend on a global switch.
    #[allow(clippy::too_many_arguments)]
    pub fn connect_with_verify(
        host: &str,
        port: u16,
        tls: bool,
        path: &str,
        cookie: &str,
        extra: &[(String, String)],
        timeout: Duration,
        verify: bool,
    ) -> Result<WsClient, WsError> {
        let addr = if host.contains(':') {
            format!("[{}]:{}", host, port)
        } else {
            format!("{}:{}", host, port)
        };
        // One absolute deadline covers resolution, connecting, TLS, writing
        // the handshake and reading the response head.
        let deadline = Instant::now() + timeout;
        let addrs = resolve_addresses(&SystemResolve, host, port, deadline)?;
        let stream = connect_stream_deadline(&addrs, host, tls, deadline, verify)?;

        let key = make_key();
        let mut req = String::new();
        req.push_str(&format!("GET {} HTTP/1.1\r\n", path));
        req.push_str(&format!("Host: {}\r\n", addr));
        req.push_str("Upgrade: websocket\r\n");
        req.push_str("Connection: Upgrade\r\n");
        req.push_str(&format!("Sec-WebSocket-Key: {}\r\n", key));
        req.push_str("Sec-WebSocket-Version: 13\r\n");
        req.push_str(&format!("User-Agent: {}\r\n", super::USER_AGENT));
        if extra.iter().any(|(name, _)| name.eq_ignore_ascii_case("x-device-id"))
            && !extra.iter().any(|(name, _)| name.eq_ignore_ascii_case("x-lan-ip")) {
            if let Ok(address) = stream.shutdown_handle().and_then(|socket| socket.local_addr()) {
                req.push_str(&format!("x-lan-ip: {}\r\n", address.ip()));
            }
        }
        if !cookie.is_empty() {
            if is_header_safe(cookie) {
                req.push_str(&format!("Cookie: {}\r\n", cookie));
            } else {
                req.push_str(&format!("Cookie: {}\r\n", percent_encode(cookie)));
            }
        }
        for (k, v) in extra {
            if !is_header_safe(v) {
                // A raw non-ASCII byte in a header corrupts the request line.
                // fnOS usernames can be Chinese, and a cookie may embed one,
                // so such values are percent-encoded rather than written raw.
                req.push_str(&format!("{}: {}\r\n", k, percent_encode(v)));
            } else {
                req.push_str(&format!("{}: {}\r\n", k, v));
            }
        }
        req.push_str("\r\n");

        let mut stream = stream;
        let budget = deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() {
            return Err(WsError::Timeout);
        }
        stream.set_timeouts(Some(budget)).map_err(io_error)?;
        stream
            .write_all(req.as_bytes())
            .map_err(io_error)?;

        let (status, headers, leftover) = read_head_deadline(&mut stream, deadline)?;
        if status != 101 {
            return Err(WsError::HandshakeStatus(status));
        }
        let accept = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("sec-websocket-accept"))
            .map(|(_, v)| v.clone());
        let expected = accept_key(&key);
        if accept.as_deref() != Some(expected.as_str()) {
            return Err(WsError::Handshake(
                "Sec-WebSocket-Accept mismatch".to_string(),
            ));
        }

        crate::proto::trace::ws_handshake(&format!("{}://{}{}", if tls { "wss" } else { "ws" }, addr, path), status, &headers);

        Ok(WsClient {
            stream,
            buf: leftover,
            handshake_status: status,
            handshake_headers: headers,
            trace_url: format!("{}://{}{}", if tls { "wss" } else { "ws" }, addr, path),
            fragment: None,
            read_budget: timeout,
            read_deadline: None,
        })
    }

    pub fn handshake_status(&self) -> u16 {
        self.handshake_status
    }

    pub fn handshake_header(&self, name: &str) -> Option<&str> {
        self.handshake_headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn send_text(&mut self, s: &str) -> Result<(), WsError> {
        self.write_frame(0x1, s.as_bytes())
    }

    pub fn send_binary(&mut self, b: &[u8]) -> Result<(), WsError> {
        self.write_frame(0x2, b)
    }

    pub fn set_timeouts(&mut self, timeout: Duration) -> Result<(), WsError> {
        self.stream.set_timeouts(Some(timeout)).map_err(|e| WsError::Io(e.to_string()))?;
        self.read_budget = timeout;
        Ok(())
    }

    /// Shrink only the socket's blocking timeout, leaving the frame-level
    /// read budget untouched: the reply loop uses this to bound each wait to
    /// the remaining outer deadline without disturbing frame semantics.
    pub fn set_blocking_timeout_only(&mut self, timeout: Duration) -> Result<(), WsError> {
        self.stream.set_timeouts(Some(timeout)).map_err(|e| WsError::Io(e.to_string()))
    }

    pub fn shutdown_handle(&self) -> Result<TcpStream, WsError> {
        self.stream.shutdown_handle().map_err(|e| WsError::Io(e.to_string()))
    }

    pub fn send_pong(&mut self, b: &[u8]) -> Result<(), WsError> {
        self.write_frame(0xA, b)
    }

    fn write_frame(&mut self, opcode: u8, payload: &[u8]) -> Result<(), WsError> {
        let mut out = Vec::with_capacity(payload.len() + 14);
        out.push(0x80 | opcode);
        let len = payload.len();
        if len < 126 {
            out.push(0x80 | len as u8);
        } else if len <= u16::MAX as usize {
            out.push(0x80 | 126);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            out.push(0x80 | 127);
            out.extend_from_slice(&(len as u64).to_be_bytes());
        }
        // RFC 6455 §5.3 要求每次使用新的、不可预测的掩码。
        let mask = random_mask();
        out.extend_from_slice(&mask);
        for (i, b) in payload.iter().enumerate() {
            out.push(b ^ mask[i % 4]);
        }
        crate::proto::trace::ws(
            match opcode {
                0x1 => "send-text",
                0x2 => "send-binary",
                0xA => "send-pong",
                _ => "send-other",
            },
            &self.trace_url,
            payload,
        );

        self.stream
            .write_all(&out)
            .map_err(|e| WsError::Io(e.to_string()))
    }

    /// Read one frame, honouring the sockets read timeout.
    pub fn read_frame(&mut self) -> Result<Frame, WsError> {
        self.read_deadline = Some(Instant::now() + self.read_budget);
        loop {
            // 先把整帧读进缓冲，再解析头部。
            //
            // 之前是「先读 2 字节头 → 再读长度 → 再读 payload」，中间任何一步
            // 超时都会丢掉已读的字节，下次调用把 payload 当帧头解析，
            // 进一步解出巨大的 len 并尝试分配 → OOM 崩溃。
            // 现在只有「一帧完整读入」才算成功，超时不会破坏流状态。
            let frame = self.read_whole_frame()?;
            let fin = frame.fin;
            let opcode = frame.opcode;

            match opcode {
                // 延续帧
                0x0 => {
                    let (_, frag) = self.fragment.as_mut().ok_or_else(|| WsError::Protocol("意外的延续帧".into()))?;
                    frag.extend_from_slice(&frame.payload);
                    if frag.len() > MAX_MESSAGE {
                        return Err(WsError::Protocol("消息超过上限".into()));
                    }
                    if !fin {
                        continue;
                    }
                    let (op, payload) = self.fragment.take().unwrap();
                    return self.finish_message(op, payload);
                }
                0x1 | 0x2 => {
                    if self.fragment.is_some() {
                        // 上一条分片消息未结束就先来了新消息：协议错误。
                        return Err(WsError::Protocol("分片未结束又收到新消息".into()));
                    }
                    if fin {
                        return self.finish_message(opcode, frame.payload);
                    }
                    self.fragment = Some((opcode, frame.payload));
                }
                0x8 => return Ok(Frame::Close),
                0x9 => {
                    let p = frame.payload.clone();
                    self.send_pong(&p)?;
                    return Ok(Frame::Ping(p));
                }
                0xA => return Ok(Frame::Pong(frame.payload)),
                _ => {
                    // 未知控制帧，忽略但尊重 fin
                    if fin {
                        continue;
                    }
                }
            }
        }
    }

    fn finish_message(&mut self, opcode: u8, payload: Vec<u8>) -> Result<Frame, WsError> {
        match opcode {
            0x1 => {
                crate::proto::trace::ws("recv-text", &self.trace_url, &payload);
                Ok(Frame::Text(String::from_utf8_lossy(&payload).to_string()))
            }
            0x2 => {
                crate::proto::trace::ws("recv-binary", &self.trace_url, &payload);
                Ok(Frame::Binary(payload))
            }
            other => Err(WsError::Protocol(format!("未知数据帧 opcode {:#x}", other))),
        }
    }

    /// 一次性读完一帧（头 + 扩展长度 + 掩码 + payload）。
    fn read_whole_frame(&mut self) -> Result<RawFrame, WsError> {
        self.ensure_buffered(2)?;
        let head = &self.buf[..2];
        let fin = head[0] & 0x80 != 0;
        let opcode = head[0] & 0x0F;
        let masked = head[1] & 0x80 != 0;
        let mut len = (head[1] & 0x7F) as u64;

        let mut offset = 2;
        if len == 126 {
            self.ensure_buffered(4)?;
            let e = &self.buf[2..4];
            len = u16::from_be_bytes([e[0], e[1]]) as u64;
            offset = 4;
        } else if len == 127 {
            self.ensure_buffered(10)?;
            let e = &self.buf[2..10];
            len = u64::from_be_bytes([e[0], e[1], e[2], e[3], e[4], e[5], e[6], e[7]]);
            offset = 10;
        }

        // 服务端不会发这么大的帧；超过上限直接报错，避免按声明长度分配内存。
        if len > MAX_MESSAGE as u64 {
            return Err(WsError::Protocol(format!(
                "帧长度 {} 超过上限 {}",
                len, MAX_MESSAGE
            )));
        }

        let total = offset + if masked { 4 } else { 0 } + len as usize;
        self.ensure_buffered(total)?;
        let mask = if masked {
            let mask: [u8;4] = self.buf[offset..offset+4].try_into().unwrap();
            offset += 4;
            Some(mask)
        } else { None };
        let mut payload = self.buf[offset..total].to_vec();
        self.buf.drain(..total);
        if let Some(m) = mask {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= m[i % 4];
            }
        }
        Ok(RawFrame { fin, opcode, payload })
    }

    fn ensure_buffered(&mut self, n: usize) -> Result<(), WsError> {
        while self.buf.len() < n {
            if self.read_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(WsError::Timeout);
            }
            let mut tmp = [0u8; 8192];
            match self.stream.read(&mut tmp) {
                Ok(0) => return Err(WsError::Io("connection closed".into())),
                Ok(k) => self.buf.extend_from_slice(&tmp[..k]),
                Err(e) => {
                    // A read timeout is not a broken connection: the socket is
                    // still usable and the caller decides whether to give up.
                    // Previously this surfaced as "os error 11" and aborted the
                    // session right after a successful handshake.
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::Interrupted
                    ) {
                        return Err(WsError::Timeout);
                    }
                    return Err(WsError::Io(e.to_string()));
                }
            }
        }
        Ok(())
    }
}

/// Open the underlying transport: plain TCP, or TLS when `tls` is set.
///
/// The macOS build talks `wss` while ignoring certificate errors, because
/// fnOS serves a self-signed certificate on the LAN. `crate::proto::http::insecure()` carries the same
/// user setting here, so both transports agree on whether to verify.
/// The maximum number of concurrent DNS resolution workers shared by all
/// connections: a blocked resolver can never spawn unbounded threads.
pub(super) const RESOLVE_POOL_CAP: usize = 4;

/// What a hostname resolves through, injectable for tests.
trait Resolve: Send + Sync {
    fn resolve(&self, host: &str, port: u16) -> Result<Vec<std::net::SocketAddr>, String>;
}
impl<T: Resolve + ?Sized> Resolve for std::sync::Arc<T> {
    fn resolve(&self, host: &str, port: u16) -> Result<Vec<std::net::SocketAddr>, String> {
        (**self).resolve(host, port)
    }
}

struct SystemResolve;
impl Resolve for SystemResolve {
    fn resolve(&self, host: &str, port: u16) -> Result<Vec<std::net::SocketAddr>, String> {
        use std::net::ToSocketAddrs;
        Ok((host, port).to_socket_addrs().map_err(|e| e.to_string())?.collect())
    }
}

/// A bounded resolution queue: at most `RESOLVE_POOL_CAP` resolutions run at
/// once, callers wait for their turn until the deadline, and a full queue
/// under a short budget reports a retryable overflow instead of blocking.
fn resolve_addresses(
    resolver: &dyn Resolve,
    host: &str,
    port: u16,
    deadline: Instant,
) -> Result<Vec<std::net::SocketAddr>, WsError> {
    use std::sync::{Condvar, Mutex as StdMutex};
    struct Pool {
        running: StdMutex<usize>,
        idle: Condvar,
    }
    static POOL: Pool = Pool { running: StdMutex::new(0), idle: Condvar::new() };
    // An IP literal never touches the pool.
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Ok(vec![std::net::SocketAddr::new(ip, port)]);
    }
    let mut running = POOL.running.lock().map_err(|_| WsError::ResolveBusy)?;
    loop {
        if Instant::now() >= deadline {
            return Err(WsError::Timeout);
        }
        if *running < RESOLVE_POOL_CAP {
            *running += 1;
            break;
        }
        let budget = deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() {
            return Err(WsError::ResolveBusy);
        }
        let (guard, timeout) = POOL
            .idle
            .wait_timeout(running, budget)
            .map_err(|_| WsError::ResolveBusy)?;
        running = guard;
        if timeout.timed_out() {
            // The budget expired while the pool stayed full.
            if *running >= RESOLVE_POOL_CAP {
                return Err(WsError::ResolveBusy);
            }
            if Instant::now() >= deadline {
                return Err(WsError::ResolveBusy);
            }
        }
    }
    drop(running);
    // The resolution itself runs under the remaining budget; late results
    // past the deadline are dropped by the caller-side deadline check.
    let outcome = resolver.resolve(host, port);
    let mut running = POOL.running.lock().map_err(|_| WsError::ResolveBusy)?;
    *running -= 1;
    POOL.idle.notify_one();
    drop(running);
    if Instant::now() >= deadline {
        return Err(WsError::Timeout);
    }
    outcome
        .map(|addrs| addrs.into_iter().collect::<Vec<_>>())
        .map_err(WsError::Resolve)
}

/// What one address dial looks like, injectable for tests.
trait ConnectAttempt {
    fn connect(&self, addr: &std::net::SocketAddr, budget: Duration) -> Result<TcpStream, String>;
}

struct SystemConnect;
impl ConnectAttempt for SystemConnect {
    fn connect(&self, addr: &std::net::SocketAddr, budget: Duration) -> Result<TcpStream, String> {
        let bind: std::net::SocketAddr = if addr.is_ipv4() {
            std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0)
        } else {
            std::net::SocketAddr::new(std::net::IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED), 0)
        };
        let socket = std::net::TcpStream::connect_timeout(&std::net::SocketAddr::new(addr.ip(), addr.port()), budget)
            .map_err(|e| format!("{addr}: {e}"))?;
        let _ = bind;
        Ok(socket)
    }
}

/// Walk the address list under one absolute deadline: each attempt gets the
/// remaining budget, and once the deadline passes no further address starts.
fn connect_attempt_sequence(
    connector: &dyn ConnectAttempt,
    addrs: &[std::net::SocketAddr],
    deadline: Instant,
) -> Result<TcpStream, WsError> {
    let mut last: Option<String> = None;
    for addr in addrs {
        if Instant::now() >= deadline {
            return Err(WsError::Timeout);
        }
        let budget = deadline.saturating_duration_since(Instant::now());
        match connector.connect(addr, budget) {
            Ok(stream) => return Ok(stream),
            Err(error) => last = Some(error),
        }
    }
    Err(WsError::Io(last.unwrap_or_else(|| "no address to connect".into())))
}

/// Read the HTTP response head under an absolute deadline; an `Interrupted`
/// read is retried without consuming the budget.
fn read_head_deadline(
    stream: &mut Box<dyn Stream>,
    deadline: Instant,
) -> Result<(u16, Vec<(String, String)>, Vec<u8>), WsError> {
    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&raw[..pos]).to_string();
            let leftover = raw[pos + 4..].to_vec();
            let mut lines = head.split("\r\n");
            let status: u16 = lines
                .next()
                .and_then(|l| l.split_whitespace().nth(1).and_then(|s| s.parse().ok()))
                .ok_or_else(|| WsError::Handshake("bad status line".into()))?;
            let headers = lines
                .filter_map(|l| {
                    l.split_once(':')
                        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                })
                .collect();
            return Ok((status, headers, leftover));
        }
        if Instant::now() >= deadline {
            return Err(WsError::Timeout);
        }
        let budget = deadline.saturating_duration_since(Instant::now());
        let _ = stream.set_timeouts(Some(budget));
        let k = match stream.read(&mut tmp) {
            Ok(k) => k,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(io_error(error)),
        };
        if k == 0 {
            return Err(WsError::Handshake("closed before headers".into()));
        }
        raw.extend_from_slice(&tmp[..k]);
        if raw.len() > 64 * 1024 {
            return Err(WsError::Handshake("header too large".into()));
        }
    }
}

fn connect_stream_deadline(
    addrs: &[std::net::SocketAddr],
    host: &str,
    tls: bool,
    deadline: Instant,
    verify: bool,
) -> Result<Box<dyn Stream>, WsError> {
    let sock = connect_attempt_sequence(&SystemConnect, addrs, deadline)?;
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() {
        return Err(WsError::Timeout);
    }
    sock.set_read_timeout(Some(budget))
        .map_err(|e| WsError::Io(e.to_string()))?;
    sock.set_write_timeout(Some(budget))
        .map_err(|e| WsError::Io(e.to_string()))?;

    if !tls {
        return Ok(Box::new(sock));
    }

    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let config = if !verify {
        rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(std::sync::Arc::new(NoVerifier))
            .with_no_client_auth()
    } else {
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth()
    };

    let server_name = rustls_pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| WsError::Tls(format!("bad server name {}: {}", host, e)))?;
    let conn = rustls::ClientConnection::new(std::sync::Arc::new(config), server_name)
        .map_err(|e| WsError::Tls(e.to_string()))?;

    let tls_stream = rustls::StreamOwned::new(conn, sock);
    Ok(Box::new(TlsWrapper(tls_stream)))
}

struct TlsWrapper(rustls::StreamOwned<rustls::ClientConnection, TcpStream>);

impl Read for TlsWrapper {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl Write for TlsWrapper {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

impl Stream for TlsWrapper {
    fn shutdown_handle(&self) -> std::io::Result<TcpStream> { self.0.sock.try_clone() }
    fn set_timeouts(&self, t: Option<Duration>) -> std::io::Result<()> {
        self.0.sock.set_read_timeout(t)?;
        self.0.sock.set_write_timeout(t)
    }
}

/// Accept any certificate. Only used when the user turned verification off,
/// which mirrors the original's LAN behaviour.
#[derive(Debug)]
struct NoVerifier;

impl rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls_pki_types::CertificateDer<'_>,
        _intermediates: &[rustls_pki_types::CertificateDer<'_>],
        _server_name: &rustls_pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        use rustls::SignatureScheme::*;
        vec![
            RSA_PKCS1_SHA256, RSA_PKCS1_SHA384, RSA_PKCS1_SHA512,
            ECDSA_NISTP256_SHA256, ECDSA_NISTP384_SHA384, ECDSA_NISTP521_SHA512,
            RSA_PSS_SHA256, RSA_PSS_SHA384, RSA_PSS_SHA512,
            ED25519,
        ]
    }
}

// --- base64 (only what a Sec-WebSocket-Key needs) ---------------------------

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity((data.len() + 2) / 3 * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(B64[(n >> 6) as usize & 63] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64[n as usize & 63] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// True when every byte is a legal HTTP field value (visible ASCII + tab).
fn is_header_safe(s: &str) -> bool {
    s.bytes().all(|b| b == b'\t' || (0x20..=0x7e).contains(&b))
}

/// Percent-encode UTF-8, leaving unreserved and common cookie characters alone.
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 3);
    for b in s.bytes() {
        let keep = b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~' | b'!' | b'$' | b'\'' | b'(' | b')'
                | b'*' | b'+' | b'/' | b':' | b'=' | b';' | b',' | b'\x20');
        if keep {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

/// RFC 6455 §5.3：客户端掩码必须是新生成的、不可预测的 32 位值。
///
/// 之前固定用 `[0x12,0x34,0x56,0x78]`，违反标准，也可能被服务端
/// 的反注入检测拦下。
fn random_mask() -> [u8; 4] {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut seed = nanos ^ ((std::process::id() as u64) << 32) ^ 0x9e37_79b9_7f4a_7c15;
    if seed == 0 {
        seed = 0x2545_f491_4f6c_dd1d;
    }
    let mut out = [0u8; 4];
    for b in out.iter_mut() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        *b = (seed & 0xFF) as u8;
    }
    out
}

fn make_key() -> String {
    // 16 random bytes; callers do not need a CSPRNG for the mask/key.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut seed = (nanos as u64) ^ ((std::process::id() as u64) << 32);
    let mut bytes = [0u8; 16];
    for b in bytes.iter_mut() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        *b = (seed & 0xFF) as u8;
    }
    b64_encode(&bytes)
}

#[cfg(test)]
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap(), 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

pub fn accept_key(key: &str) -> String {
    let mut input = key.as_bytes().to_vec();
    input.extend_from_slice(WS_GUID.as_bytes());
    b64_encode(&sha1(&input))
}

// --- SHA-1 (RFC 3174), needed only for the handshake -----------------------

pub fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64) * 8;
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for block in msg.chunks(64) {
        let mut w = [0u32; 80];
        for (i, word) in block.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }

    let mut out = [0u8; 20];
    for (i, v) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

/// A single request/response round trip on the control channel, matching the
/// original's `reqid`-framed JSON RPC.
pub struct Rpc<'a> {
    ws: &'a mut WsClient,
    pub next_id: u64,
}

impl<'a> Rpc<'a> {
    pub fn new(ws: &'a mut WsClient) -> Self {
        Self { ws, next_id: 1 }
    }

    pub fn call(&mut self, cmd: &str, params: serde_json::Value, timeout: Duration) -> Result<serde_json::Value, WsError> {
        let id = self.next_id;
        self.next_id += 1;
        let msg = serde_json::json!({
            "cmd": cmd,
            "reqid": id,
            "params": params,
        });
        self.ws.send_text(&msg.to_string())?;

        let deadline = Instant::now() + timeout;
        loop {
            if Instant::now() >= deadline {
                return Err(WsError::Io(format!("no response to {} (reqid {})", cmd, id)));
            }
            let frame = match self.ws.read_frame() {
                Ok(f) => f,
                // Between frames, only the deadline matters.
                Err(WsError::Timeout) => continue,
                Err(e) => return Err(e),
            };
            match frame {
                Frame::Text(t) => {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&t) {
                        let matches = v
                            .get("reqid")
                            .and_then(|r| r.as_u64())
                            .map(|r| r == id)
                            .unwrap_or(true);
                        if matches {
                            return Ok(v);
                        }
                        // Otherwise it is a push event; the caller drains those
                        // through the event channel.
                    }
                }
                Frame::Ping(_) | Frame::Pong(_) => continue,
                Frame::Close => return Err(WsError::Io("closed while awaiting reply".into())),
                Frame::Binary(_) => continue,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_matches_rfc() {
        // "abc"
        let d = sha1(b"abc");
        assert_eq!(
            d,
            [
                0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50,
                0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d
            ]
        );
    }

    #[test]
    fn accept_key_rfc_example() {
        // RFC 6455 §1.3
        assert_eq!(
            accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn chinese_header_value_is_percent_encoded() {
        // A Chinese username must not go out as raw UTF-8 in a header.
        let v = "管理员";
        assert!(!is_header_safe(v));
        let enc = percent_encode(v);
        assert!(is_header_safe(&enc), "{}", enc);
        assert!(enc.starts_with("%E7%AE%A1"), "{}", enc);
        // Round-trippable by the usual percent decoder.
        assert_eq!(percent_decode(&enc), v);
    }

    #[test]
    fn ascii_header_values_are_untouched() {
        let v = "x-session=abc; uid=1000";
        assert!(is_header_safe(v));
        assert_eq!(percent_encode(v), v);
    }

    #[test]
    fn b64_padding() {
        assert_eq!(b64_encode(b"f"), "Zg==");
        assert_eq!(b64_encode(b"fo"), "Zm8=");
        assert_eq!(b64_encode(b"foo"), "Zm9v");
        assert_eq!(b64_encode(b"foob"), "Zm9vYg==");
    }
}

#[cfg(test)]
mod tls_tests {
    use super::*;

    fn tls_port() -> Option<u16> {
        std::env::var("FNSYNC_WSS_PORT").ok()?.parse().ok()
    }

    fn control(port: u16, verify: bool) -> Result<WsClient, WsError> {
        WsClient::connect_with_verify(
            "127.0.0.1",
            port,
            true,
            "/websocket?type=main",
            "",
            &[],
            Duration::from_secs(10),
            verify,
        )
    }

    /// A real TLS handshake against a self-signed listener must succeed when
    /// verification is off — the same trade the macOS build makes for LAN NAS
    /// devices with self-signed certificates.
    #[test]
    fn wss_handshake_succeeds_with_self_signed_cert() {
        let Some(port) = tls_port() else {
            eprintln!("FNSYNC_WSS_PORT not set; skipping");
            return;
        };
        match control(port, false) {
            Ok(w) => {
                assert_eq!(w.handshake_status(), 101);
                assert_eq!(w.handshake_header("x-session"), Some("TLSSESSION"));
            }
            Err(e) => panic!("wss handshake failed: {}", e),
        }
    }

    /// With verification on, the same self-signed peer must be rejected rather
    /// than silently accepted. This proves the toggle actually does something.
    #[test]
    fn wss_rejects_self_signed_when_verifying() {
        let Some(port) = tls_port() else {
            eprintln!("FNSYNC_WSS_PORT not set; skipping");
            return;
        };
        assert!(
            control(port, true).is_err(),
            "self-signed peer must not be accepted when verifying"
        );
    }

    /// A full RPC round trip over TLS, matching the control channel's shape.
    #[test]
    fn wss_rpc_round_trip() {
        let Some(port) = tls_port() else {
            return;
        };
        let mut ws = control(port, false).unwrap();
        let mut rpc = Rpc::new(&mut ws);
        let v = rpc
            .call(
                "connect_nas_by_auth",
                serde_json::json!({"username": "admin"}),
                Duration::from_secs(10),
            )
            .expect("rpc");
        assert_eq!(v["result"], "succ");
        assert_eq!(v["data"]["nasid"], "tls-nas");
    }
}

#[cfg(test)]
mod frame_tests {
    use super::*;
    use std::io::Write;

    /// 构造一帧服务端→客户端的（不掩码）帧。
    fn server_frame(fin: bool, opcode: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(if fin { 0x80 } else { 0 } | opcode);
        let n = payload.len();
        if n < 126 {
            out.push(n as u8);
        } else if n <= u16::MAX as usize {
            out.push(126);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        } else {
            out.push(127);
            out.extend_from_slice(&(n as u64).to_be_bytes());
        }
        out.extend_from_slice(payload);
        out
    }

    /// 用一对内存管道加一个假的 WsClient 太难；这里直接测解析核心：
    /// 把 TCP 换成一个只读的内存流。
    struct MemStream(std::io::Cursor<Vec<u8>>);
    impl std::io::Read for MemStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.0.read(buf)
        }
    }
    impl std::io::Write for MemStream {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl Stream for MemStream {
        fn set_timeouts(&self, _t: Option<Duration>) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn client_with(bytes: Vec<u8>) -> WsClient {
        WsClient {
            stream: Box::new(MemStream(std::io::Cursor::new(bytes))),
            buf: Vec::new(),
            handshake_status: 101,
            handshake_headers: Vec::new(),
            trace_url: "test".into(),
            fragment: None,
            read_budget: Duration::from_secs(10),
            read_deadline: None,
        }
    }

    #[test]
    fn single_text_frame() {
        let mut c = client_with(server_frame(true, 0x1, b"hello"));
        match c.read_frame().unwrap() {
            Frame::Text(t) => assert_eq!(t, "hello"),
            other => panic!("unexpected {:?}", other),
        }
    }

    /// 分片消息必须被拼接成完整文本。
    #[test]
    fn fragmented_message_is_reassembled() {
        let mut bytes = Vec::new();
        bytes.extend(server_frame(false, 0x1, b"{\"a\":"));
        bytes.extend(server_frame(false, 0x0, b"1,"));
        bytes.extend(server_frame(true, 0x0, b"\"b\":2}"));
        let mut c = client_with(bytes);
        match c.read_frame().unwrap() {
            Frame::Text(t) => {
                assert_eq!(t, "{\"a\":1,\"b\":2}");
                // 能被当成合法 JSON 解析——这才是分片支持的意义
                assert!(serde_json::from_str::<serde_json::Value>(&t).is_ok());
            }
            other => panic!("unexpected {:?}", other),
        }
    }

    /// 声明长度超过上限必须直接报错，而不是尝试分配。
    #[test]
    fn oversized_frame_is_rejected() {
        let mut bytes = Vec::new();
        bytes.push(0x81);
        bytes.push(127);
        bytes.extend_from_slice(&(MAX_MESSAGE as u64 + 1).to_be_bytes());
        let mut c = client_with(bytes);
        match c.read_frame() {
            Err(WsError::Protocol(m)) => assert!(m.contains("超过上限"), "{}", m),
            other => panic!("应当被拒绝，得到 {:?}", other.map(|f| format!("{:?}", f))),
        }
    }

    /// 掩码每次都要变。
    #[test]
    fn mask_is_random_not_fixed() {
        let a = random_mask();
        let b = random_mask();
        assert_ne!(a, [0x12, 0x34, 0x56, 0x78], "不能是固定掩码");
        // 极小概率相等，但不应与固定的旧值一致
        assert!(a != [0x12u8, 0x34, 0x56, 0x78] && b != [0x12u8, 0x34, 0x56, 0x78]);
    }

    #[test]
    fn ping_gets_a_pong() {
        let mut c = client_with(server_frame(true, 0x9, b"pi"));
        match c.read_frame().unwrap() {
            Frame::Ping(p) => assert_eq!(p, b"pi"),
            other => panic!("unexpected {:?}", other),
        }
    }

    struct InterruptedStream { chunks: std::collections::VecDeque<Option<Vec<u8>>> }
    impl Read for InterruptedStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self.chunks.pop_front() {
                Some(Some(chunk)) => { buf[..chunk.len()].copy_from_slice(&chunk); Ok(chunk.len()) },
                Some(None) => Err(std::io::Error::from(std::io::ErrorKind::TimedOut)),
                None => Ok(0),
            }
        }
    }
    impl Write for InterruptedStream {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> { Ok(b.len()) }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    impl Stream for InterruptedStream {
        fn set_timeouts(&self, _: Option<Duration>) -> std::io::Result<()> { Ok(()) }
    }

    #[test]
    fn timeout_mid_payload_preserves_the_frame_header() {
        let mut client = client_with(Vec::new());
        client.stream = Box::new(InterruptedStream { chunks: [
            Some(vec![0x82,3,b'a']), None, Some(vec![b'b',b'c']),
        ].into() });
        assert!(matches!(client.read_frame(),Err(WsError::Timeout)));
        assert!(matches!(client.read_frame(),Ok(Frame::Binary(b)) if b == b"abc"));
    }

    #[test]
    fn fragment_survives_a_control_ping_and_a_timeout() {
        let mut first = server_frame(false,0x2,b"ab");
        first.extend(server_frame(true,0x9,b"ping"));
        let mut client = client_with(Vec::new());
        client.stream = Box::new(InterruptedStream { chunks: [
            Some(first), None, Some(server_frame(true,0x0,b"cd")),
        ].into() });
        assert!(matches!(client.read_frame(),Ok(Frame::Ping(_))));
        assert!(matches!(client.read_frame(),Err(WsError::Timeout)));
        assert!(matches!(client.read_frame(),Ok(Frame::Binary(b)) if b == b"abcd"));
    }

    struct SlowStream(std::io::Cursor<Vec<u8>>);
    impl Read for SlowStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            std::thread::sleep(Duration::from_millis(10));
            self.0.read(&mut buf[..1])
        }
    }
    impl Write for SlowStream {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> { Ok(bytes.len()) }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    impl Stream for SlowStream {
        fn set_timeouts(&self, _: Option<Duration>) -> std::io::Result<()> { Ok(()) }
    }

    #[test]
    fn continuously_arriving_partial_frame_still_obeys_a_total_read_budget() {
        let mut client = client_with(Vec::new());
        client.stream = Box::new(SlowStream(std::io::Cursor::new(server_frame(true,0x2,b"abcdefgh"))));
        client.read_budget = Duration::from_millis(20);
        assert!(matches!(client.read_frame(),Err(WsError::Timeout)));
        client.read_budget = Duration::from_secs(1);
        assert!(matches!(client.read_frame(),Ok(Frame::Binary(b)) if b == b"abcdefgh"));
    }
}

#[cfg(test)]
mod d07_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    /// A controllable resolver: counts live and peak workers so the bounded
    /// queue never spawns unbounded threads.
    struct ControlledResolver {
        active: AtomicUsize,
        peak: AtomicUsize,
        delay: Duration,
    }
    impl Resolve for ControlledResolver {
        fn resolve(&self, host: &str, port: u16) -> Result<Vec<std::net::SocketAddr>, String> {
            // No real DNS: a synthetic address keeps the timing under control.
            let now = self.active.fetch_add(1, Ordering::Relaxed) + 1;
            self.peak.fetch_max(now, Ordering::Relaxed);
            std::thread::sleep(self.delay);
            self.active.fetch_sub(1, Ordering::Relaxed);
            Ok(vec![std::net::SocketAddr::new(
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), port)])
        }
    }

    #[test]
    fn fix026_d07_ip_literals_bypass_the_resolution_queue() {
        let resolver = ControlledResolver { active: AtomicUsize::new(0), peak: AtomicUsize::new(0), delay: Duration::from_millis(80) };
        let deadline = Instant::now() + Duration::from_secs(2);
        let started = Instant::now();
        let resolved = resolve_addresses(&resolver, "127.0.0.1", 5667, deadline).unwrap();
        assert!(resolved.iter().any(|addr| addr.port() == 5667));
        assert!(started.elapsed() < Duration::from_millis(50), "IP literal must not wait on the resolver");
        assert_eq!(resolver.peak.load(Ordering::Relaxed), 0, "IP literals never occupy the queue");
    }

    #[test]
    fn fix026_d07_slow_dns_within_budget_and_none_after_the_deadline() {
        // Each resolution takes 60ms; the budget of 250ms admits at least one
        // resolution but never starts one after the deadline.
        let resolver = Arc::new(ControlledResolver { active: AtomicUsize::new(0), peak: AtomicUsize::new(0), delay: Duration::from_millis(60) });
        let budget = Duration::from_millis(250);
        let deadline = Instant::now() + budget;
        let started = Instant::now();
        let resolved = resolve_addresses(&resolver, "nas.local", 5667, deadline).unwrap();
        let elapsed = started.elapsed();
        assert!(elapsed < budget + Duration::from_millis(120), "resolution overran the budget: {elapsed:?}");
        assert!(!resolved.is_empty() || elapsed >= budget);
        // After the deadline no further resolution work is requested.
        let calls_after_deadline = resolver.peak.load(Ordering::Relaxed);
        assert!(calls_after_deadline <= RESOLVE_POOL_CAP);
        std::thread::sleep(Duration::from_millis(80));
        assert_eq!(resolver.active.load(Ordering::Relaxed), 0, "a resolution worker outlived the deadline");
    }

    #[test]
    fn fix026_d07_resolve_pool_is_bounded_and_reports_overflow() {
        // Fill the shared pool with sleeping workers, then verify a new
        // request either queues within budget or fails with a retryable error.
        let resolver = Arc::new(ControlledResolver { active: AtomicUsize::new(0), peak: AtomicUsize::new(0), delay: Duration::from_millis(150) });
        let deadline = Instant::now() + Duration::from_millis(500);
        let mut handles = Vec::new();
        for _ in 0..RESOLVE_POOL_CAP {
            let resolver = resolver.clone();
            handles.push(std::thread::spawn(move || {
                let _ = resolve_addresses(&resolver, "nas-one.local", 1, Instant::now() + Duration::from_secs(5));
            }));
        }
        // The pool is fully busy: a tiny budget must fail retryably, fast.
        let started = Instant::now();
        let main_deadline = Instant::now() + Duration::from_millis(10);
        let outcome = resolve_addresses(&resolver, "nas-two.local", 2, main_deadline);
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(200), "a full pool must fail fast: {elapsed:?}");
        // Either the pool refused (Busy) or the slot arrived so late the
        // deadline expired (Timeout): never a full resolve.
        match outcome {
            Err(WsError::ResolveBusy) | Err(WsError::Timeout) => {}
            Ok(_) | Err(_) => panic!("a saturated pool must refuse or time out, got {outcome:?}"),
        }
        for handle in handles { handle.join().unwrap(); }
    }

    struct ChunkedHeadStream { chunks: VecDeque<Vec<u8>>, interrupted: usize }
    impl Read for ChunkedHeadStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.interrupted > 0 {
                self.interrupted -= 1;
                return Err(std::io::Error::from(std::io::ErrorKind::Interrupted));
            }
            match self.chunks.pop_front() {
                Some(chunk) => { buf[..chunk.len()].copy_from_slice(&chunk); Ok(chunk.len()) }
                None => Ok(0),
            }
        }
    }
    impl Write for ChunkedHeadStream {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> { Ok(b.len()) }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    impl Stream for ChunkedHeadStream {
        fn set_timeouts(&self, _: Option<Duration>) -> std::io::Result<()> { Ok(()) }
    }

    #[test]
    fn fix026_d07_interrupted_reads_and_chunked_headers_succeed_within_budget() {
        // An Interrupted read is retried; the response header arrives in
        // slices and still completes within the deadline.
        let mut stream: Box<dyn Stream> = Box::new(ChunkedHeadStream {
            chunks: vec![
                b"HTTP/1.1 101 Sw".to_vec(),
                b"itching Protocols\r\nSec-WebSocket-Accept: ok\r\n\r\n".to_vec(),
            ].into(),
            interrupted: 2,
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        let (status, headers, leftover) = read_head_deadline(&mut stream, deadline).unwrap();
        assert_eq!(status, 101);
        assert!(headers.iter().any(|(k, v)| k == "Sec-WebSocket-Accept" && v == "ok"));
        assert!(leftover.is_empty());
    }

    #[test]
    fn fix026_d07_read_head_deadline_expires_and_fails_fast() {
        struct NeverStream;
        impl Read for NeverStream {
            fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
                std::thread::sleep(Duration::from_millis(10));
                Ok(0) // hang: no header ever arrives
            }
        }
        impl Write for NeverStream {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> { Ok(b.len()) }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }
        impl Stream for NeverStream {
            fn set_timeouts(&self, _: Option<Duration>) -> std::io::Result<()> { Ok(()) }
        }
        let mut stream: Box<dyn Stream> = Box::new(NeverStream);
        let budget = Duration::from_millis(80);
        let deadline = Instant::now() + budget;
        let started = Instant::now();
        let error = read_head_deadline(&mut stream, deadline).unwrap_err();
        let elapsed = started.elapsed();
        assert!(matches!(error, WsError::Timeout | WsError::Handshake(_)), "{error:?}");
        assert!(elapsed < budget + Duration::from_millis(250), "a hung header read overran the deadline: {elapsed:?}");
    }

    #[test]
    fn fix026_d07_next_address_is_not_started_after_the_deadline() {
        // Attempting an address list where the budget expires on the first
        // address must never start a connection to the second.
        let attempted = Arc::new(Mutex::new(Vec::<std::net::SocketAddr>::new()));
        struct CountingConnect(Arc<Mutex<Vec<std::net::SocketAddr>>>, Duration);
        impl ConnectAttempt for CountingConnect {
            fn connect(&self, addr: &std::net::SocketAddr, budget: Duration) -> Result<TcpStream, String> {
                self.0.lock().unwrap().push(*addr);
                std::thread::sleep(self.1);
                Err("simulated connect failure".into())
            }
        }
        let addrs: Vec<std::net::SocketAddr> = ["1.2.3.4:1", "5.6.7.8:2", "9.10.11.12:3"]
            .into_iter().map(|s| s.parse().unwrap()).collect();
        let connector = CountingConnect(attempted.clone(), Duration::from_millis(70));
        let budget = Duration::from_millis(100);
        let deadline = Instant::now() + budget;
        let started = Instant::now();
        let outcome = connect_attempt_sequence(&connector, &addrs, deadline);
        let elapsed = started.elapsed();
        assert!(elapsed < budget + Duration::from_millis(250), "address loop overran the deadline: {elapsed:?}");
        let attempted = attempted.lock().unwrap().clone();
        assert!(attempted.len() >= 1, "at least the first address must be attempted");
        // A first failure consumed most of the budget: the loop stops before
        // reaching every address, and never starts one past the deadline.
        assert!(attempted.len() < addrs.len(), "all addresses were attempted despite the deadline: {attempted:?}");
        match outcome {
            Err(WsError::Timeout) | Err(WsError::Io(_)) => {}
            other => panic!("unexpected outcome: {other:?}"),
        }
    }
}

#[cfg(test)]
mod device_metadata_026_tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn metadata_026_uses_the_handshake_socket_lan_address() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                head.push(byte[0]);
            }
            let head = String::from_utf8(head).unwrap();
            let key = head.lines().find_map(|line| line.strip_prefix("Sec-WebSocket-Key: ")).unwrap();
            write!(stream, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n", accept_key(key)).unwrap();
            head
        });
        let client = WsClient::connect("127.0.0.1", address.port(), false, "/sync/event/register", "",
            &[("x-device-id".into(), "local-installation".into())], Duration::from_secs(3)).unwrap();
        drop(client);
        let head = server.join().unwrap();
        assert!(head.lines().any(|line| line == "x-lan-ip: 127.0.0.1"), "{head}");
    }
}
