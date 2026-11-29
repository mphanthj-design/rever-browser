//! The control socket on Windows: the same wire as the Unix socket, carried by
//! a named pipe. The app's data dir has no place for a socket file, so the
//! path it is given only seeds the pipe's name; what clients dial is the
//! `\\.\pipe\…` address `path()` reports.
//!
//! ```text
//! → {"token":"…","tool":"list_requests","args":{}}
//! ← {"ok":true,"result":{…}}
//! ← {"ok":false,"error":"…"}
//! ```

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use interprocess::local_socket::prelude::*;
use interprocess::local_socket::{
    ConnectOptions, GenericNamespaced, ListenerOptions, Name, ToNsName,
};
use serde_json::{Value, json};

/// One tool call, as the CLI wrote it.
pub struct Call {
    pub tool: String,
    pub args: Value,
}

impl Call {
    /// `{"tool":"list_requests","args":{…}}`; `args` may be left out.
    fn parse(request: &Value) -> Result<Call, String> {
        let tool = request["tool"]
            .as_str()
            .ok_or_else(|| "request has no `tool`".to_owned())?;
        let args = request.get("args").cloned().unwrap_or(Value::Null);
        Ok(Call {
            tool: tool.to_owned(),
            args,
        })
    }
}

/// What the transport hands back: a tool result, or the reason there is none.
pub struct Reply {
    pub ok: bool,
    pub payload: Value,
}

impl Reply {
    pub fn result(value: Value) -> Self {
        Self {
            ok: true,
            payload: value,
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            ok: false,
            payload: Value::String(message),
        }
    }

    fn to_line(&self) -> String {
        let envelope = if self.ok {
            json!({ "ok": true, "result": self.payload })
        } else {
            json!({ "ok": false, "error": self.payload })
        };
        format!("{envelope}\n")
    }
}

/// Runs one call. The adapter crate owns dispatch; this module owns the wire.
pub type Handler = Arc<dyn Fn(Call) -> Reply + Send + Sync>;

/// The pipe's name inside `\\.\pipe\`, derived from the socket path the caller
/// would have used on Unix, so two data dirs never share a pipe.
fn pipe_name(path: &Path) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut hasher);
    format!("rever-{:016x}", hasher.finish())
}

fn ns_name(pipe: &str) -> Result<Name<'_>, String> {
    pipe.to_ns_name::<GenericNamespaced>()
        .map_err(|e| format!("bad pipe name {pipe}: {e}"))
}

/// The address clients dial, in the shape the endpoint file publishes.
fn pipe_path(pipe: &str) -> PathBuf {
    PathBuf::from(format!(r"\\.\pipe\{pipe}"))
}

/// A listening pipe. Dropping it stops the accept loop and frees the name.
pub struct ControlServer {
    /// The `\\.\pipe\…` address, not a filesystem path.
    address: PathBuf,
    pipe: String,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl ControlServer {
    pub fn path(&self) -> &Path {
        &self.address
    }

    /// Stops the accept loop; the pipe name goes away with the listener.
    pub fn close(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        if self.thread.is_none() {
            return;
        }
        self.stop.store(true, Ordering::Relaxed);
        // A blocking accept cannot be interrupted, so knock on the door: the
        // accepted connection wakes it, the loop sees the flag and exits.
        if let Ok(name) = ns_name(&self.pipe) {
            let _ = ConnectOptions::new().name(name).connect_sync();
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Binds the pipe for `path` and answers calls in the background.
///
/// Named pipes carry no mode bits; the token is the only lock on the door,
/// same as on Unix where the file mode is the other one.
pub fn serve(path: &Path, token: &str, handler: Handler) -> Result<ControlServer, String> {
    let pipe = pipe_name(path);
    // A live listener means another instance already serves this data dir.
    // Taking the name over is not possible anyway: Windows refuses to
    // overwrite a named pipe, so a second bind would fail on its own.
    if let Ok(name) = ns_name(&pipe)
        && ConnectOptions::new().name(name).connect_sync().is_ok()
    {
        return Err(format!(
            "another instance already serves {}",
            pipe_path(&pipe).display()
        ));
    }
    let name = ns_name(&pipe)?;
    let listener = ListenerOptions::new()
        .name(name)
        .create_sync()
        .map_err(|e| format!("failed to bind {pipe}: {e}"))?;

    let stop = Arc::new(AtomicBool::new(false));
    let token = token.to_owned();
    let thread_stop = stop.clone();
    let thread = std::thread::Builder::new()
        .name("rever-control".to_owned())
        .spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok(stream) => {
                        if thread_stop.load(Ordering::Relaxed) {
                            break;
                        }
                        let token = token.clone();
                        let handler = handler.clone();
                        // One thread per client: a scan's workers may all be
                        // talking at once, and each call blocks on the page.
                        let _ = std::thread::Builder::new()
                            .name("rever-control-client".to_owned())
                            .spawn(move || serve_client(stream, &token, &handler));
                    }
                    // A bad connection is one client's problem, not the server's.
                    Err(_) => continue,
                }
            }
        })
        .map_err(|e| format!("failed to start the control socket thread: {e}"))?;

    Ok(ControlServer {
        address: pipe_path(&pipe),
        pipe,
        stop,
        thread: Some(thread),
    })
}

fn serve_client(stream: LocalSocketStream, token: &str, handler: &Handler) {
    // `&Stream` reads and writes, so one Arc serves both halves without a
    // deprecated `split`.
    let stream = Arc::new(stream);
    let reader = BufReader::new(stream.as_ref());
    let mut writer = stream.as_ref();
    for line in reader.lines() {
        let reply = match line {
            Ok(line) if !line.trim().is_empty() => answer(&line, token, handler),
            Ok(_) => continue,
            Err(_) => break,
        };
        if writer.write_all(reply.to_line().as_bytes()).is_err() {
            break;
        }
        let _ = writer.flush();
    }
}

fn answer(line: &str, token: &str, handler: &Handler) -> Reply {
    let Ok(request) = serde_json::from_str::<Value>(line) else {
        return Reply::error("request is not JSON");
    };
    if request["token"].as_str() != Some(token) {
        return Reply::error("bad token");
    }
    match Call::parse(&request) {
        Ok(call) => (handler)(call),
        Err(message) => Reply::error(message),
    }
}

/// Dial the pipe `serve` bound for `path`. `endpoint.socket` carries the
/// `\\.\pipe\…` address on this platform.
pub fn connect(address: &str) -> Result<LocalSocketStream, String> {
    let pipe = address
        .strip_prefix(r"\\.\pipe\")
        .ok_or_else(|| format!("not a pipe address: {address}"))?;
    let name = ns_name(pipe)?;
    ConnectOptions::new()
        .name(name)
        .connect_sync()
        .map_err(|e| format!("control socket {address}: {e}"))
}
