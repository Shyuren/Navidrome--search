use super::*;
use std::collections::HashSet;
use tokio::net::UnixStream;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Socket {
    Query,
    Admin,
}
impl Socket {
    pub fn other(self) -> Self {
        match self {
            Self::Query => Self::Admin,
            Self::Admin => Self::Query,
        }
    }
}

#[derive(Default)]
pub struct Access {
    query: HashSet<u32>,
    admin: HashSet<u32>,
}
impl Access {
    pub fn allow(&mut self, socket: Socket, uid: u32) {
        match socket {
            Socket::Query => &mut self.query,
            Socket::Admin => &mut self.admin,
        }
        .insert(uid);
    }
    pub fn authorize(&self, socket: Socket, stream: &UnixStream) -> Result<(), Error> {
        let uid = stream.peer_cred().map_err(|_| Error::Denied)?.uid();
        let allowed = match socket {
            Socket::Query => &self.query,
            Socket::Admin => &self.admin,
        };
        if allowed.contains(&uid) {
            Ok(())
        } else {
            Err(Error::Denied)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Size {
    Request,
    Response,
    Write,
}
impl Size {
    pub fn for_kind(kind: &str) -> Self {
        match kind {
            "Batch" | "Delta" => Self::Write,
            "Acquire" | "Search" | "Rank" | "Check" | "Release" | "Begin" | "Status"
            | "Publish" | "Abort" => Self::Request,
            _ => Self::Response,
        }
    }
    pub fn check(self, n: usize) -> Result<usize, Error> {
        let max = match self {
            Self::Request => 32768,
            Self::Response => 524288,
            Self::Write => 8388608,
        };
        if n > max {
            Err(Error::Size)
        } else {
            Ok(n)
        }
    }
    /// Pass every raw header occurrence before HTTP normalization.
    pub fn length(self, headers: &[(&str, &str)]) -> Result<usize, Error> {
        let mut length = None;
        let mut seen = HashSet::new();
        for &(key, value) in headers {
            let key = key.to_ascii_lowercase();
            if !seen.insert(key.clone()) {
                return Err(Error::Invalid);
            }
            match key.as_str() {
                "content-length"
                    if value.bytes().all(|b| b.is_ascii_digit())
                        && !value.is_empty()
                        && (value == "0" || !value.starts_with('0')) =>
                {
                    length = Some(value.parse::<usize>().map_err(|_| Error::Size)?);
                }
                "host" if value == "localhost" => {}
                "content-type"
                    if value == "application/json"
                        || (self == Self::Response && value == "text/plain; version=0.0.4") => {}
                "connection"
                    if value.eq_ignore_ascii_case("keep-alive")
                        || value.eq_ignore_ascii_case("close") => {}
                _ => return Err(Error::Invalid),
            }
        }
        self.check(length.ok_or(Error::Invalid)?)
    }
}

#[derive(Debug)]
pub struct Route {
    pub request: Option<&'static str>,
    pub reply: &'static str,
}
impl Route {
    pub fn resolve(socket: Socket, method: &str, path: &str) -> Result<Self, Error> {
        let (request, reply) = match (socket, method, path) {
            (Socket::Query, "POST", "/v1/acquire") => (Some("Acquire"), "AcquireReply"),
            (Socket::Query, "POST", "/v1/search") => (Some("Search"), "SearchReply"),
            (Socket::Query, "POST", "/v1/rank") => (Some("Rank"), "RankReply"),
            (Socket::Query, "POST", "/v1/check") => (Some("Check"), "CheckReply"),
            (Socket::Query, "POST", "/v1/release") => (Some("Release"), "ReleaseReply"),
            (Socket::Admin, "POST", "/v1/begin") => (Some("Begin"), "BeginReply"),
            (Socket::Admin, "POST", "/v1/batch") => (Some("Batch"), "BatchReply"),
            (Socket::Admin, "POST", "/v1/delta") => (Some("Delta"), "DeltaReply"),
            (Socket::Admin, "POST", "/v1/publish") => (Some("Publish"), "PublishReply"),
            (Socket::Admin, "POST", "/v1/status") => (Some("Status"), "StatusReply"),
            (Socket::Admin, "POST", "/v1/abort") => (Some("Abort"), "AbortReply"),
            (Socket::Query, "GET", "/readyz") => (None, "Ready"),
            (Socket::Query, "GET", "/metrics") => (None, "Metrics"),
            _ => return Err(Error::Invalid),
        };
        Ok(Self { request, reply })
    }
    pub fn read(&self, headers: &[(&str, &str)], body: &[u8]) -> Result<Option<Message>, Error> {
        let size = self.request.map(Size::for_kind).unwrap_or(Size::Request);
        size.check(body.len())?;
        if self.request.is_none()
            && !headers
                .iter()
                .any(|(n, _)| n.eq_ignore_ascii_case("content-length"))
        {
            let mut all = headers.to_vec();
            all.push(("content-length", "0"));
            size.length(&all)?;
        } else if size.length(headers)? != body.len() {
            return Err(Error::Invalid);
        }
        match self.request {
            None if body.is_empty() => Ok(None),
            None => Err(Error::Invalid),
            Some(kind) => decode(kind, body).map(Some),
        }
    }
    pub fn respond(&self, message: &Message) -> Result<(u16, Vec<u8>), Error> {
        let status = match message {
            Message::Failure(f) => f.error.status(),
            _ if message.kind() != self.reply => return Err(Error::Schema),
            Message::Ready(r) if !r.ready => 503,
            _ => 200,
        };
        Ok((status, message.encode()?))
    }
}
impl Error {
    pub fn status(self) -> u16 {
        match self {
            Self::Invalid => 400,
            Self::Denied => 403,
            Self::Stale | Self::Conflict => 409,
            Self::Size => 413,
            Self::Schema => 422,
            Self::Busy => 429,
            Self::Unready | Self::Corrupt => 503,
            Self::Deadline => 504,
        }
    }
}

impl Access {
    /// Check the kernel identity before revealing route or payload errors.
    pub fn route(
        &self,
        stream: &UnixStream,
        socket: Socket,
        method: &str,
        path: &str,
    ) -> Result<Route, Error> {
        self.authorize(socket, stream)?;
        Route::resolve(socket, method, path)
    }
}

impl Error {
    pub fn response(self, rid: Option<&str>) -> (u16, Vec<u8>) {
        let failure = Failure {
            v: 1,
            rid: rid.filter(|id| is_hex(id, 32)).map(str::to_owned),
            error: self,
        };
        (
            self.status(),
            serde_json::to_vec(&failure).expect("serializable failure DTO"),
        )
    }
}
