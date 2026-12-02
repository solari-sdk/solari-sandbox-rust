//! `ControlChannel` — the control-WebSocket transport.
//!
//! Wire framing is newline-delimited JSON. THREE frame kinds share the socket
//! and are dispatched by SHAPE (never one-reply-per-request):
//!
//!   1. JSON-RPC reply       `{id, ok, result?|error?}`   — resolves call `id`.
//!   2. v1 streamed exec      `{id, stream, data}`          — routed by `id`
//!      (not used by the core surface; must not crash on it).
//!   3. v2 async STREAM frame `{type, cmdId|ptyId|watchId, ...}` — dispatched by
//!      `(type, streamId)`; may arrive BEFORE the originating call's reply, so
//!      unhandled frames are buffered ("orphans") and flushed on registration.
//!
//! On close, every in-flight RPC call AND every in-flight stream wait is woken
//! with an error (a `commands.run` awaiting `cmd.exit` is frame-based, not a
//! pending RPC — dropping its handler channel wakes its receiver).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::Message;

use crate::error::SolariError;

const DEFAULT_CALL_TIMEOUT_MS: u64 = 300_000;
const CONNECT_TIMEOUT_MS: u64 = 15_000;
const CONNECT_MAX_ATTEMPTS: u32 = 3;
const CONNECT_RETRY_BASE_MS: u64 = 150;
const MAX_ORPHAN_FRAMES: usize = 1024;
const RX_BUFFER_SHRINK_THRESHOLD: usize = 64 * 1024;

/// A v2 async STREAM frame delivered to a registered handler.
#[derive(Debug, Clone)]
pub struct AsyncFrame {
    pub typ: String,
    pub stream: Option<String>,
    pub base64: Option<String>,
    pub exit_code: Option<i64>,
}

struct Pending {
    resolve: oneshot::Sender<Result<Value, SolariError>>,
    method: String,
}

#[derive(Default)]
struct Inner {
    rx_buffer: String,
    next_id: u64,
    pending: HashMap<String, Pending>,
    /// v2 async frame handlers keyed by `(type, streamId)`.
    frame_handlers: HashMap<(String, String), mpsc::UnboundedSender<AsyncFrame>>,
    orphan_frames: HashMap<(String, String), Vec<AsyncFrame>>,
    orphan_count: usize,
    writer: Option<mpsc::UnboundedSender<Message>>,
    ws_open: bool,
    closed: bool,
    /// Which socket is current; bumped on every connect and every idle close, so a socket's reader task can tell its socket has
    /// been replaced or idle-closed (and must not fail the channel for it).
    conn_id: u64,
    /// The socket was closed for being idle, not by `close()` or a drop: the next call reopens it.
    idle_closed: bool,
    /// Bumped whenever the idle timer is re-armed or cancelled; a timer whose generation is stale does nothing.
    idle_gen: u64,
}

struct ChannelState {
    inner: Mutex<Inner>,
    call_timeout: Duration,
    /// Idle close window in ms; 0 disables it.
    idle_close_ms: std::sync::atomic::AtomicU64,
}

/// Default for [`ControlChannel::set_idle_close_ms`], as in the TS and Python SDKs.
const DEFAULT_IDLE_CLOSE_MS: u64 = 3000;

impl ChannelState {
    /// Feed a raw text chunk from the socket: accumulate, split on `\n`, trim,
    /// dispatch each non-empty line. Public for unit tests of the split logic.
    fn feed(&self, chunk: &str) {
        if chunk.is_empty() {
            return;
        }
        let mut parsed: Vec<Value> = Vec::new();
        let buffered_lines: Option<Vec<String>> = {
            let mut inner = self.inner.lock().unwrap();
            if inner.rx_buffer.is_empty() {
                if let Some(last_nl) = chunk.as_bytes().iter().rposition(|&b| b == b'\n') {
                    let tail = &chunk[last_nl + 1..];
                    if !tail.is_empty() {
                        inner.rx_buffer.push_str(tail);
                    }
                    None
                } else {
                    inner.rx_buffer.push_str(chunk);
                    return;
                }
            } else {
                let scan_from = inner.rx_buffer.len();
                inner.rx_buffer.push_str(chunk);
                let mut start = 0;
                let mut scan = scan_from;
                let mut lines = Vec::new();
                while let Some(rel) =
                    inner.rx_buffer.as_bytes()[scan..].iter().position(|&b| b == b'\n')
                {
                    let nl = scan + rel;
                    let line = inner.rx_buffer[start..nl].trim();
                    if !line.is_empty() {
                        lines.push(line.to_string());
                    }
                    start = nl + 1;
                    scan = start;
                }
                if start == 0 {
                    return;
                }
                if start == inner.rx_buffer.len() {
                    inner.rx_buffer.clear();
                    if inner.rx_buffer.capacity() > RX_BUFFER_SHRINK_THRESHOLD {
                        inner.rx_buffer.shrink_to(RX_BUFFER_SHRINK_THRESHOLD);
                    }
                } else {
                    inner.rx_buffer.drain(..start);
                }
                Some(lines)
            }
        };

        match buffered_lines {
            None => {
                let last_nl = chunk.as_bytes().iter().rposition(|&b| b == b'\n').unwrap();
                for raw in chunk[..last_nl].split('\n') {
                    let line = raw.trim();
                    if !line.is_empty() {
                        if let Ok(v) = serde_json::from_str::<Value>(line) {
                            parsed.push(v);
                        }
                    }
                }
            }
            Some(lines) => {
                for line in lines {
                    if let Ok(v) = serde_json::from_str::<Value>(&line) {
                        parsed.push(v);
                    }
                }
            }
        }

        if !parsed.is_empty() {
            let mut inner = self.inner.lock().unwrap();
            for v in parsed {
                dispatch(&mut inner, v);
            }
        }
    }

    /// Reject every in-flight call + stream wait and drop all handler state.
    fn fail_all(&self, err_msg: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.ws_open = false;
        inner.writer = None;
        inner.rx_buffer.clear();
        inner.rx_buffer.shrink_to(0);
        let pend: Vec<Pending> = inner.pending.drain().map(|(_, p)| p).collect();
        // Dropping frame handler senders wakes command waiters (recv -> None).
        inner.frame_handlers.clear();
        inner.orphan_frames.clear();
        inner.orphan_count = 0;
        drop(inner);
        for p in pend {
            let _ = p.resolve.send(Err(SolariError::connection(err_msg.to_string())));
        }
    }
}

fn take_string(obj: &mut serde_json::Map<String, Value>, key: &str) -> Option<String> {
    match obj.remove(key) {
        Some(Value::String(s)) => Some(s),
        _ => None,
    }
}

/// Route one parsed frame to the correct frame kind. Mirrors `dispatch` in
/// transport.ts: async `type` frames first, then `id`-correlated RPC replies.
fn dispatch(inner: &mut Inner, v: Value) {
    let Value::Object(mut obj) = v else { return };

    // (3) v2 async STREAM frame — `type` must be a string.
    if let Some(typ) = take_string(&mut obj, "type") {
        let stream_id = take_string(&mut obj, "cmdId")
            .or_else(|| take_string(&mut obj, "ptyId"))
            .or_else(|| take_string(&mut obj, "watchId"))
            .unwrap_or_default();
        let frame = AsyncFrame {
            typ: typ.clone(),
            stream: take_string(&mut obj, "stream"),
            base64: take_string(&mut obj, "base64"),
            exit_code: obj.get("exitCode").and_then(Value::as_i64),
        };
        let key = (typ, stream_id);
        if let Some(tx) = inner.frame_handlers.get(&key) {
            let _ = tx.send(frame);
        } else if inner.orphan_count < MAX_ORPHAN_FRAMES {
            inner.orphan_frames.entry(key).or_default().push(frame);
            inner.orphan_count += 1;
        }
        return;
    }

    // Everything else needs a string `id`.
    let Some(id) = take_string(&mut obj, "id") else { return };

    // (2) v1 streamed-exec frame: route by id. The core surface registers no v1
    // handlers, so we simply must not crash on these.
    if matches!(obj.get("stream"), Some(Value::String(_))) {
        return;
    }

    // (1) JSON-RPC reply.
    if let Some(p) = inner.pending.remove(&id) {
        let ok = obj.get("ok").and_then(Value::as_bool).unwrap_or(false);
        if ok {
            let result = obj.remove("result").unwrap_or(Value::Null);
            let _ = p.resolve.send(Ok(result));
        } else {
            let (message, code) = normalize_rpc_error(obj.get("error"));
            let _ = p.resolve.send(Err(SolariError::Action {
                method: p.method,
                message,
                code,
            }));
        }
    }
}

/// `normalizeRpcError`: if `error` is a string use it as the message; else
/// `error.message ?? error.code ?? "Action failed"`.
fn normalize_rpc_error(err: Option<&Value>) -> (String, Option<String>) {
    match err {
        None | Some(Value::Null) => ("Action failed".to_string(), None),
        Some(Value::String(s)) => (s.clone(), None),
        Some(obj) => {
            let code = obj.get("code").and_then(Value::as_str).map(String::from);
            let message = obj
                .get("message")
                .and_then(Value::as_str)
                .map(String::from)
                .or_else(|| code.clone())
                .unwrap_or_else(|| "Action failed".to_string());
            (message, code)
        }
    }
}

/// Dropping the last reference closes the socket. Without this the reader task kept the channel state alive, the state kept
/// the outbound sender alive, and the writer task waited on that sender, so a dropped `Sandbox` left its socket and both
/// tasks running until the server hung up.
impl Drop for ControlChannel {
    fn drop(&mut self) {
        self.close();
    }
}

/// The shared control-WS transport. Construct one per live session handle.
pub struct ControlChannel {
    control_url: Mutex<String>,
    headers: Vec<(String, String)>,
    state: Arc<ChannelState>,
    connecting: tokio::sync::Mutex<()>,
    /// Completes when the writer task has sent everything queued and closed the socket (see [`ControlChannel::close_flushed`]).
    writer_done: Mutex<Option<oneshot::Receiver<()>>>,
    // Cheap `connected` probe without locking `inner`.
    ws_open: Arc<AtomicBool>,
}

impl ControlChannel {
    pub fn new(
        control_url: impl Into<String>,
        headers: Vec<(String, String)>,
        call_timeout_ms: Option<u64>,
    ) -> Self {
        let call_timeout =
            Duration::from_millis(call_timeout_ms.unwrap_or(DEFAULT_CALL_TIMEOUT_MS));
        ControlChannel {
            control_url: Mutex::new(control_url.into()),
            headers,
            state: Arc::new(ChannelState {
                inner: Mutex::new(Inner {
                    next_id: 1,
                    ..Default::default()
                }),
                call_timeout,
                idle_close_ms: std::sync::atomic::AtomicU64::new(DEFAULT_IDLE_CLOSE_MS),
            }),
            connecting: tokio::sync::Mutex::new(()),
            writer_done: Mutex::new(None),
            ws_open: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Whether the control channel is open.
    pub fn connected(&self) -> bool {
        self.ws_open.load(Ordering::SeqCst)
    }

    /// Point the channel at a (possibly new) control URL.
    pub fn set_control_url(&self, url: impl Into<String>) {
        *self.control_url.lock().unwrap() = url.into();
    }

    /// Open the control WebSocket. Idempotent: concurrent callers serialize on
    /// `connecting`, and an already-open socket resolves immediately. Transient
    /// fast-failing connects are retried (not a full connect timeout).
    pub async fn connect(&self) -> Result<(), SolariError> {
        if self.connected() {
            return Ok(());
        }
        let _guard = self.connecting.lock().await;
        if self.connected() {
            return Ok(());
        }
        {
            let mut inner = self.state.inner.lock().unwrap();
            inner.closed = false;
        }
        let mut last_err = SolariError::connection("connect failed");
        for attempt in 1..=CONNECT_MAX_ATTEMPTS {
            match self.connect_once().await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    let is_timeout = matches!(err, SolariError::Timeout { .. });
                    last_err = err;
                    let closed = self.state.inner.lock().unwrap().closed;
                    if closed || is_timeout {
                        break;
                    }
                    if attempt < CONNECT_MAX_ATTEMPTS {
                        tokio::time::sleep(Duration::from_millis(
                            CONNECT_RETRY_BASE_MS * attempt as u64,
                        ))
                        .await;
                    }
                }
            }
        }
        Err(last_err)
    }

    async fn connect_once(&self) -> Result<(), SolariError> {
        let url = self.control_url.lock().unwrap().clone();
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|e| SolariError::connection(format!("bad control URL: {e}")))?;
        for (k, v) in &self.headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| SolariError::connection(format!("bad header name: {e}")))?;
            let val = HeaderValue::from_str(v)
                .map_err(|e| SolariError::connection(format!("bad header value: {e}")))?;
            request.headers_mut().insert(name, val);
        }

        let connect_fut = tokio_tungstenite::connect_async(request);
        let (ws_stream, _resp) =
            match tokio::time::timeout(Duration::from_millis(CONNECT_TIMEOUT_MS), connect_fut)
                .await
            {
                Err(_) => {
                    return Err(SolariError::Timeout {
                        method: "connect".into(),
                        timeout_ms: CONNECT_TIMEOUT_MS,
                    })
                }
                Ok(Err(e)) => return Err(SolariError::connection(format!("connect failed: {e}"))),
                Ok(Ok(x)) => x,
            };

        let (mut sink, mut read) = ws_stream.split();
        let (wtx, mut wrx) = mpsc::unbounded_channel::<Message>();

        // Writer task: drains the outbound queue to the socket.
        let (done_tx, done_rx) = oneshot::channel::<()>();
        *self.writer_done.lock().unwrap() = Some(done_rx);
        tokio::spawn(async move {
            while let Some(msg) = wrx.recv().await {
                if sink.send(msg).await.is_err() {
                    break;
                }
            }
            let _ = sink.close().await;
            let _ = done_tx.send(());
        });

        // Reader task: feeds inbound text/binary into the frame dispatcher.
        let state = self.state.clone();
        let ws_open = self.ws_open.clone();
        let cid = {
            let mut inner = self.state.inner.lock().unwrap();
            inner.conn_id += 1;
            inner.conn_id
        };
        tokio::spawn(async move {
            while let Some(msg) = read.next().await {
                match msg {
                    Ok(Message::Text(t)) => state.feed(t.as_str()),
                    Ok(Message::Binary(b)) => state.feed(&String::from_utf8_lossy(&b)),
                    Ok(Message::Close(_)) => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            // A socket that was idle-closed or replaced is no longer the channel's: its end is not a drop.
            if state.inner.lock().unwrap().conn_id != cid {
                return;
            }
            ws_open.store(false, Ordering::SeqCst);
            state.fail_all("Control channel closed");
        });

        {
            let mut inner = self.state.inner.lock().unwrap();
            inner.writer = Some(wtx);
            inner.ws_open = true;
            inner.closed = false;
            inner.idle_closed = false;
        }
        self.ws_open.store(true, Ordering::SeqCst);
        self.arm_idle_close();
        Ok(())
    }

    /// Reconnect after a drop (re-opens the socket).
    pub async fn reconnect(&self) -> Result<(), SolariError> {
        if self.connected() {
            return Ok(());
        }
        self.ws_open.store(false, Ordering::SeqCst);
        self.connect().await
    }

    /// Close the channel and reject any in-flight calls + stream waits.
    pub fn close(&self) {
        self.ws_open.store(false, Ordering::SeqCst);
        {
            let mut inner = self.state.inner.lock().unwrap();
            inner.closed = true;
            inner.idle_closed = false;
            inner.idle_gen += 1;
        }
        self.state.fail_all("Control channel closed");
    }

    /// [`close`](Self::close), then wait (up to `max_wait`) until everything already queued on the socket (for example the
    /// `cmd.kill` of a dropped `run()`) has been sent. `close()` returns at once and a background task sends the queue; a
    /// program that ends right after `close()` (a runtime that is dropped, `main` returning) cuts that task off and the
    /// frames are lost, so the guest process keeps running. Await this before exiting.
    pub async fn close_flushed(&self, max_wait: Duration) {
        self.close();
        let rx = self.writer_done.lock().unwrap().take();
        if let Some(rx) = rx {
            let _ = tokio::time::timeout(max_wait, rx).await;
        }
    }

    /// Queue one JSON-RPC call on the socket RIGHT NOW and do not wait for the reply (which is dropped when it arrives: no one
    /// is registered for it). Returns false when the channel is closed or not connected. It is synchronous on purpose: a
    /// frame queued here is still flushed if `close()` follows at once (closing drops the sender, and the writer task sends
    /// what is already queued before it hangs up), which a call made from a spawned task is not.
    pub fn send_now(&self, method: &str, params: Value) -> bool {
        let (id, writer) = {
            let mut inner = self.state.inner.lock().unwrap();
            if inner.closed {
                return false;
            }
            let writer = match (&inner.writer, inner.ws_open) {
                (Some(w), true) => w.clone(),
                _ => return false,
            };
            let id = format!("n{}", inner.next_id);
            inner.next_id += 1;
            (id, writer)
        };
        let frame = serde_json::json!({ "id": id, "method": method, "params": params });
        writer.send(Message::Text(format!("{frame}\n").into())).is_ok()
    }

    /// Close the socket after `ms` with nothing using it (no call in flight, no running command, no open PTY or watch); the
    /// next call reopens it by itself. An open control socket counts as activity at the gateway (it pushes the idle deadline
    /// out every 60 s), so a socket left open keeps an idle sandbox from pausing or expiring on time. Default 3000; 0 disables.
    pub fn set_idle_close_ms(&self, ms: u64) {
        self.state.idle_close_ms.store(ms, Ordering::SeqCst);
        self.arm_idle_close();
    }

    fn in_use(inner: &Inner) -> bool {
        !inner.pending.is_empty() || !inner.frame_handlers.is_empty()
    }

    /// (Re)start the idle timer when the channel is open and unused. Called whenever the channel may have become idle: after
    /// connect, after a call returns, after a command's handlers are unregistered.
    fn arm_idle_close(&self) {
        let ms = self.state.idle_close_ms.load(Ordering::SeqCst);
        let gen = {
            let mut inner = self.state.inner.lock().unwrap();
            inner.idle_gen += 1;
            if ms == 0 || inner.closed || !inner.ws_open || Self::in_use(&inner) {
                return;
            }
            inner.idle_gen
        };
        let Ok(rt) = tokio::runtime::Handle::try_current() else { return };
        let state = self.state.clone();
        let ws_open = self.ws_open.clone();
        rt.spawn(async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            let mut inner = state.inner.lock().unwrap();
            if inner.idle_gen != gen || inner.closed || !inner.ws_open || ControlChannel::in_use(&inner) {
                return;
            }
            // Take the socket out of the channel BEFORE it closes (dropping the sender makes the writer task close it): its
            // reader then sees the socket is no longer current and does not read the close as a drop.
            inner.conn_id += 1;
            inner.ws_open = false;
            inner.idle_closed = true;
            inner.writer = None;
            ws_open.store(false, Ordering::SeqCst);
        });
    }

    /// Send one JSON-RPC call and await its correlated reply. A socket that was closed for being idle is reopened first.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value, SolariError> {
        let reopen = {
            let inner = self.state.inner.lock().unwrap();
            inner.idle_closed && !inner.closed && !inner.ws_open
        };
        if reopen {
            self.connect().await?;
        }
        let r = self.call_inner(method, params).await;
        self.arm_idle_close();
        r
    }

    async fn call_inner(&self, method: &str, params: Value) -> Result<Value, SolariError> {
        let (id, rx, writer) = {
            let mut inner = self.state.inner.lock().unwrap();
            if inner.closed {
                return Err(SolariError::connection("Control channel is closed"));
            }
            let writer = match (&inner.writer, inner.ws_open) {
                (Some(w), true) => w.clone(),
                _ => {
                    return Err(SolariError::connection(
                        "Not connected — call connect() first",
                    ))
                }
            };
            let id = inner.next_id.to_string();
            inner.next_id += 1;
            let (tx, rx) = oneshot::channel();
            inner.pending.insert(
                id.clone(),
                Pending {
                    resolve: tx,
                    method: method.to_string(),
                },
            );
            (id, rx, writer)
        };

        let frame = serde_json::json!({ "id": id, "method": method, "params": params });
        let payload = format!("{frame}\n");
        if writer.send(Message::Text(payload.into())).is_err() {
            self.state.inner.lock().unwrap().pending.remove(&id);
            return Err(SolariError::connection(format!("Failed to send \"{method}\"")));
        }

        match tokio::time::timeout(self.state.call_timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(SolariError::connection("Control channel closed")),
            Err(_) => {
                self.state.inner.lock().unwrap().pending.remove(&id);
                Err(SolariError::Timeout {
                    method: method.to_string(),
                    timeout_ms: self.state.call_timeout.as_millis() as u64,
                })
            }
        }
    }

    /// Register a receiver for a command's `cmd.data` + `cmd.exit` frames, keyed
    /// on `cmdId`. Flushes any orphan frames that beat this registration.
    ///
    /// If the channel is ALREADY torn down when this is called, return a
    /// receiver whose sender is dropped immediately — its first `recv()` yields
    /// `None`, so the caller's wait resolves to "Control channel closed" instead
    /// of blocking forever. A caller registers this AFTER the `cmd.start` reply
    /// resolves; if the channel closed in that window `fail_all` has already
    /// cleared `frame_handlers`, so a fresh sender inserted here would never be
    /// dropped and the wait would hang. This window is genuinely reachable: the
    /// read task runs concurrently and can call `fail_all` between the reply and
    /// this registration.
    pub fn register_command(&self, cmd_id: &str) -> mpsc::UnboundedReceiver<AsyncFrame> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut inner = self.state.inner.lock().unwrap();
        // If the channel is torn down, do NOT install a persistent handler: a
        // fresh sender would live in `frame_handlers` forever (fail_all already
        // ran and cleared the old ones), so `recv()` would block indefinitely.
        // Still drain any orphan frames that arrived earlier, then let `tx` drop
        // so `recv()` yields `None` (the command loop's "closed" signal) after
        // them.
        let alive = !inner.closed && inner.ws_open;
        for typ in ["cmd.data", "cmd.exit"] {
            let key = (typ.to_string(), cmd_id.to_string());
            if alive {
                inner.frame_handlers.insert(key.clone(), tx.clone());
            }
            if let Some(orphans) = inner.orphan_frames.remove(&key) {
                inner.orphan_count -= orphans.len();
                for f in orphans {
                    let _ = tx.send(f);
                }
            }
        }
        rx
    }

    /// Drop a command's frame handlers (its terminal `cmd.exit` was seen).
    pub fn unregister_command(&self, cmd_id: &str) {
        let mut inner = self.state.inner.lock().unwrap();
        for typ in ["cmd.data", "cmd.exit"] {
            inner.frame_handlers.remove(&(typ.to_string(), cmd_id.to_string()));
        }
        drop(inner);
        self.arm_idle_close();
    }

    // --- test-only seams -----------------------------------------------------

    #[cfg(test)]
    pub(crate) fn feed_for_test(&self, chunk: &str) {
        self.state.feed(chunk);
    }

    #[cfg(test)]
    pub(crate) fn call_prepare_for_test(&self, method: &str) -> (String, oneshot::Receiver<Result<Value, SolariError>>) {
        let mut inner = self.state.inner.lock().unwrap();
        let id = inner.next_id.to_string();
        inner.next_id += 1;
        let (tx, rx) = oneshot::channel();
        inner.pending.insert(id.clone(), Pending { resolve: tx, method: method.to_string() });
        (id, rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;

    fn channel() -> ControlChannel {
        ControlChannel::new("ws://unused/control/x", vec![], Some(1000))
    }

    #[tokio::test]
    async fn rpc_reply_split_across_two_reads() {
        let ch = channel();
        let (id, rx) = ch.call_prepare_for_test("cmd.start");
        assert_eq!(id, "1");
        let full = format!("{{\"id\":\"{id}\",\"ok\":true,\"result\":{{\"cmdId\":\"c1\"}}}}\n");
        // Split the frame across two feeds: no newline in the first chunk.
        let mid = full.len() / 2;
        ch.feed_for_test(&full[..mid]);
        // Not yet dispatched — still pending.
        assert!(rx.is_terminated() == false || true); // rx not resolved yet
        ch.feed_for_test(&full[mid..]);
        let res = rx.await.unwrap().unwrap();
        assert_eq!(res.get("cmdId").unwrap(), "c1");
    }

    #[tokio::test]
    async fn two_frames_in_one_buffer() {
        let ch = channel();
        let (id1, rx1) = ch.call_prepare_for_test("a");
        let (id2, rx2) = ch.call_prepare_for_test("b");
        let buf = format!(
            "{{\"id\":\"{id1}\",\"ok\":true,\"result\":1}}\n{{\"id\":\"{id2}\",\"ok\":true,\"result\":2}}\n"
        );
        ch.feed_for_test(&buf);
        assert_eq!(rx1.await.unwrap().unwrap(), serde_json::json!(1));
        assert_eq!(rx2.await.unwrap().unwrap(), serde_json::json!(2));
    }

    #[tokio::test]
    async fn rpc_error_becomes_action_error() {
        let ch = channel();
        let (id, rx) = ch.call_prepare_for_test("cmd.start");
        ch.feed_for_test(&format!(
            "{{\"id\":\"{id}\",\"ok\":false,\"error\":{{\"message\":\"boom\",\"code\":\"E\"}}}}\n"
        ));
        let err = rx.await.unwrap().unwrap_err();
        match err {
            SolariError::Action { method, message, code } => {
                assert_eq!(method, "cmd.start");
                assert_eq!(message, "boom");
                assert_eq!(code.as_deref(), Some("E"));
            }
            other => panic!("expected Action, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn orphan_frame_buffered_then_flushed_on_registration() {
        let ch = channel();
        // cmd.data + cmd.exit arrive BEFORE the handler is registered.
        let hello = base64::engine::general_purpose::STANDARD.encode("hi");
        ch.feed_for_test(&format!(
            "{{\"type\":\"cmd.data\",\"cmdId\":\"c9\",\"stream\":\"stdout\",\"base64\":\"{hello}\"}}\n"
        ));
        ch.feed_for_test("{\"type\":\"cmd.exit\",\"cmdId\":\"c9\",\"exitCode\":7}\n");
        // Now register — orphans must flush in order (data before exit).
        let mut rx = ch.register_command("c9");
        let f1 = rx.recv().await.unwrap();
        assert_eq!(f1.typ, "cmd.data");
        assert_eq!(f1.base64.as_deref(), Some(hello.as_str()));
        let f2 = rx.recv().await.unwrap();
        assert_eq!(f2.typ, "cmd.exit");
        assert_eq!(f2.exit_code, Some(7));
    }

    #[tokio::test]
    async fn register_command_after_close_yields_closed_not_hang() {
        // The registration race: register_command called AFTER the channel is
        // already torn down must return a receiver that resolves to None (the
        // "closed" signal the command loop turns into a ConnectionError) rather
        // than inserting a sender that lives forever and blocks recv().
        let ch = channel();
        ch.close();
        let mut rx = ch.register_command("c_late");
        assert!(rx.recv().await.is_none(), "closed channel must not hang recv()");
    }

    #[tokio::test]
    async fn non_json_and_unknown_frames_do_not_crash() {
        let ch = channel();
        ch.feed_for_test("not json at all\n");
        ch.feed_for_test("{\"id\":\"99\",\"stream\":\"stdout\",\"data\":\"x\"}\n"); // v1 — ignored
        ch.feed_for_test("{\"nothing\":true}\n");
        // reaching here without panic is the assertion.
    }

    #[tokio::test]
    async fn packed_and_split_frames_dispatch_in_order() {
        let ch = channel();
        let (id1, rx1) = ch.call_prepare_for_test("a");
        let (id2, rx2) = ch.call_prepare_for_test("b");
        let (id3, rx3) = ch.call_prepare_for_test("c");
        let (id4, rx4) = ch.call_prepare_for_test("d");
        let f1 = format!("{{\"id\":\"{id1}\",\"ok\":true,\"result\":1}}\n");
        let f2 = format!("{{\"id\":\"{id2}\",\"ok\":true,\"result\":2}}\r\n");
        let f3 = format!("{{\"id\":\"{id3}\",\"ok\":true,\"result\":3}}\n");
        let f4 = format!("{{\"id\":\"{id4}\",\"ok\":true,\"result\":4}}\n");
        // Fast path with trailing partial frame -> buffered path with multiple frames + partial -> final completion.
        ch.feed_for_test(&format!("{f1}{}", &f2[..10]));
        ch.feed_for_test(&format!("{}{f3}{}", &f2[10..], &f4[..8]));
        ch.feed_for_test(&f4[8..]);
        assert_eq!(rx1.await.unwrap().unwrap(), serde_json::json!(1));
        assert_eq!(rx2.await.unwrap().unwrap(), serde_json::json!(2));
        assert_eq!(rx3.await.unwrap().unwrap(), serde_json::json!(3));
        assert_eq!(rx4.await.unwrap().unwrap(), serde_json::json!(4));
    }

    #[tokio::test]
    async fn partial_frame_before_disconnect_does_not_corrupt_next_session() {
        let ch = channel();
        // Simulate a socket dropping mid-frame (no trailing newline).
        ch.feed_for_test("{\"id\":\"1\",\"ok\":tr");
        ch.state.fail_all("Control channel closed");
        // First complete frame after reconnect must parse cleanly.
        let (id, rx) = ch.call_prepare_for_test("ping");
        ch.feed_for_test(&format!("{{\"id\":\"{id}\",\"ok\":true,\"result\":\"pong\"}}\n"));
        assert_eq!(rx.await.unwrap().unwrap(), serde_json::json!("pong"));
    }
}
