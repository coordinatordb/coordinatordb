use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

pub struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    chunk: usize,
    delay: Option<Duration>,
    disconnect_after: Option<usize>,
}

impl Response {
    pub fn new(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: body.into(),
            chunk: 8192,
            delay: None,
            disconnect_after: None,
        }
    }

    pub fn status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    pub fn chunks(mut self, chunk: usize) -> Self {
        self.chunk = chunk.max(1);
        self
    }

    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    pub fn disconnect_after(mut self, bytes: usize) -> Self {
        self.disconnect_after = Some(bytes);
        self
    }

    fn write(self, stream: &mut TcpStream, sent: &AtomicUsize) -> std::io::Result<()> {
        let reason = match self.status {
            200 => "OK",
            302 => "Found",
            404 => "Not Found",
            500 => "Internal Server Error",
            _ => "Response",
        };
        let mut head = format!(
            "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
            self.status,
            reason,
            self.body.len()
        );
        for (name, value) in self.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes())?;
        let body_len = self
            .disconnect_after
            .map_or(self.body.len(), |limit| limit.min(self.body.len()));
        for chunk in self.body[..body_len].chunks(self.chunk) {
            if let Some(delay) = self.delay {
                std::thread::sleep(delay);
            }
            stream.write_all(chunk)?;
            sent.fetch_add(chunk.len(), Ordering::Relaxed);
            stream.flush()?;
        }
        Ok(())
    }
}

pub struct Server {
    address: std::net::SocketAddr,
    requests: Arc<AtomicUsize>,
    sent: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl Server {
    pub fn start(responses: Vec<Response>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let sent = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let requests = Arc::clone(&requests);
            let sent = Arc::clone(&sent);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut responses = responses.into_iter();
                let mut current = responses.next();
                while current.is_some() && !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            stream.set_nonblocking(false).unwrap();
                            stream
                                .set_read_timeout(Some(Duration::from_secs(2)))
                                .unwrap();
                            stream
                                .set_write_timeout(Some(Duration::from_secs(2)))
                                .unwrap();
                            let mut request = Vec::new();
                            let mut buffer = [0; 1024];
                            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                                match stream.read(&mut buffer) {
                                    Ok(0) => break,
                                    Ok(read) => request.extend_from_slice(&buffer[..read]),
                                    Err(_) => break,
                                }
                            }
                            if request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                                requests.fetch_add(1, Ordering::Relaxed);
                                let _ = current.take().unwrap().write(&mut stream, &sent);
                                current = responses.next();
                            }
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            })
        };
        Self {
            address,
            requests,
            sent,
            stop,
            handle: Mutex::new(Some(handle)),
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.address, path)
    }

    pub fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    pub fn sent(&self) -> usize {
        self.sent.load(Ordering::Relaxed)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.address);
        if let Some(handle) = self.handle.lock().unwrap().take() {
            let _ = handle.join();
        }
    }
}

/**
 * Multi-request HTTP/1.1 test server that serves one static payload with configurable
 * `HEAD` and `Range: bytes=start-end` (`206 Partial Content`) behavior.
 */
pub struct RangeServer {
    address: std::net::SocketAddr,
    range_requests: Arc<AtomicUsize>,
    sent: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl RangeServer {
    pub fn start(body: Vec<u8>, supports_range: bool, forbid_head: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let range_requests = Arc::new(AtomicUsize::new(0));
        let sent = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let range_requests = Arc::clone(&range_requests);
            let sent = Arc::clone(&sent);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            stream.set_nonblocking(false).unwrap();
                            stream
                                .set_read_timeout(Some(Duration::from_secs(2)))
                                .unwrap();
                            stream
                                .set_write_timeout(Some(Duration::from_secs(2)))
                                .unwrap();
                            let mut request = Vec::new();
                            let mut buffer = [0; 1024];
                            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                                match stream.read(&mut buffer) {
                                    Ok(0) => break,
                                    Ok(read) => request.extend_from_slice(&buffer[..read]),
                                    Err(_) => break,
                                }
                            }
                            if !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                                continue;
                            }
                            let req_str = String::from_utf8_lossy(&request);
                            let first_line = req_str.lines().next().unwrap_or("");
                            let is_head = first_line.starts_with("HEAD ");
                            let range_hdr = req_str.lines().find_map(|line| {
                                let (name, val) = line.split_once(':')?;
                                if name.trim().eq_ignore_ascii_case("range") {
                                    Some(val.trim().to_owned())
                                } else {
                                    None
                                }
                            });
                            if is_head {
                                if forbid_head {
                                    let _ = stream.write_all(
                                        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                                    );
                                } else {
                                    let accept = if supports_range {
                                        "Accept-Ranges: bytes\r\n"
                                    } else {
                                        "Accept-Ranges: none\r\n"
                                    };
                                    let head = format!(
                                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n{accept}Connection: close\r\n\r\n",
                                        body.len()
                                    );
                                    let _ = stream.write_all(head.as_bytes());
                                }
                                continue;
                            }
                            if supports_range
                                && let Some(range) = range_hdr.as_deref()
                                && let Some(spec) = range.strip_prefix("bytes=")
                                && let Some((start_s, end_s)) = spec.split_once('-')
                                && let (Ok(start), Ok(end)) =
                                    (start_s.parse::<usize>(), end_s.parse::<usize>())
                            {
                                if start < body.len() && start <= end {
                                    range_requests.fetch_add(1, Ordering::Relaxed);
                                    let end = end.min(body.len() - 1);
                                    let slice = &body[start..=end];
                                    let head = format!(
                                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                                        slice.len(),
                                        body.len()
                                    );
                                    let _ = stream.write_all(head.as_bytes());
                                    let _ = stream.write_all(slice);
                                    sent.fetch_add(slice.len(), Ordering::Relaxed);
                                } else {
                                    let head = format!(
                                        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                                        body.len()
                                    );
                                    let _ = stream.write_all(head.as_bytes());
                                }
                                continue;
                            }
                            let head = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(head.as_bytes());
                            let _ = stream.write_all(&body);
                            sent.fetch_add(body.len(), Ordering::Relaxed);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            })
        };
        Self {
            address,
            range_requests,
            sent,
            stop,
            handle: Mutex::new(Some(handle)),
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.address, path)
    }

    pub fn range_requests(&self) -> usize {
        self.range_requests.load(Ordering::Relaxed)
    }

    pub fn sent(&self) -> usize {
        self.sent.load(Ordering::Relaxed)
    }
}

impl Drop for RangeServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.address);
        if let Some(handle) = self.handle.lock().unwrap().take() {
            let _ = handle.join();
        }
    }
}
