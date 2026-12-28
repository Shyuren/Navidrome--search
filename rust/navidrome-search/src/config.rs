use axum::http::{HeaderName, Uri};
use search_runtime::knowledge::aliases::AliasConfig;
use std::{collections::BTreeSet, env, net::SocketAddr, path::PathBuf, time::Duration};

#[derive(Default)]
pub struct RuntimeConfig {
    pub sync: SyncConfig,
    pub http: Config,
    pub index: Option<PathBuf>,
    pub state: Option<PathBuf>,
    pub bindings: Option<PathBuf>,
    pub aliases: AliasConfig,
    pub libraries: BTreeSet<i32>,
    pub stock_version: Option<String>,
    pub atomic_acl: bool,
    pub wan: bool,
}

#[derive(Default)]
pub struct SyncConfig {
    pub db: Option<PathBuf>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub interval: Option<Duration>,
    pub mode: &'static str,
}
fn setting(key: &str) -> Result<Option<String>, InvalidConfig> {
    let short = key
        .strip_prefix("NAVIDROME_")
        .or_else(|| key.strip_prefix("SEARCH_"))
        .unwrap_or(key);
    Ok(value(&format!("SONARA_{key}"))?
        .or(value(&format!("SONARA_{short}"))?)
        .or(value(key)?))
}
impl SyncConfig {
    fn from_env() -> Result<Self, InvalidConfig> {
        let db = setting("NAVIDROME_DB_PATH")?.map(PathBuf::from);
        let user = setting("NAVIDROME_SYNC_USER")?.or(setting("NAVIDROME_USER")?);
        let password = setting("NAVIDROME_SYNC_PASS")?.or(setting("NAVIDROME_PASSWORD")?);
        let api = user.is_some() && password.is_some() && setting("NAVIDROME_URL")?.is_some();
        let mode = match setting("SEARCH_SYNC_MODE")?.as_deref().unwrap_or("auto") {
            "db" | "auto" if db.is_some() => "db",
            "api" | "auto" if api => "api",
            "off" | "auto" => "off",
            _ => return Err(InvalidConfig),
        };
        let interval = setting("SEARCH_POLL_SECONDS")?
            .or(setting("SEARCH_SYNC_INTERVAL_SECONDS")?)
            .map(|raw| {
                raw.parse::<u64>()
                    .ok()
                    .filter(|seconds| (1..=86400).contains(seconds))
                    .map(Duration::from_secs)
                    .ok_or(InvalidConfig)
            })
            .transpose()?;
        Ok(Self {
            db,
            user,
            password,
            interval,
            mode,
        })
    }
}
fn alias(primary: &str, legacy: &str) -> Result<Option<String>, InvalidConfig> {
    match (value(primary)?, value(legacy)?) {
        (Some(a), Some(b)) if a != b => Err(InvalidConfig),
        (a, b) => Ok(a.or(b)),
    }
}
impl RuntimeConfig {
    pub fn from_env() -> Result<Self, InvalidConfig> {
        let libraries = alias("SEARCH_LIBRARY_IDS", "M3_LIBRARY_IDS")?.unwrap_or_default();
        let libraries = libraries
            .split_terminator(',')
            .map(|raw| {
                raw.trim()
                    .parse::<i32>()
                    .ok()
                    .filter(|id| *id > 0)
                    .ok_or(InvalidConfig)
            })
            .collect::<Result<_, _>>()?;
        let bindings = match (value("WORK_KB_BINDINGS_PATH")?, value("WORK_KB_BINDINGS")?) {
            (Some(path), Some(other)) if path != other => return Err(InvalidConfig),
            (path, other) => path.or(other).map(Into::into),
        };
        let sync = SyncConfig::from_env()?;
        let mut state = setting("SEARCH_STATE_DIR")?.map(PathBuf::from);
        if state.is_none() && sync.mode != "off" {
            state = Some("./sonara-state".into());
        }
        let index = setting("SEARCH_INDEX_DIR")?
            .map(PathBuf::from)
            .or_else(|| state.as_ref().map(|root| root.join("index")));
        let config = Self {
            sync,
            http: Config::from_env()?,
            index,
            state,
            bindings,
            aliases: AliasConfig {
                directory: value("SEARCH_ALIASES_DIR")?.map(Into::into),
                ..Default::default()
            }
            .with_env(),
            libraries,
            stock_version: alias("NAVIDROME_SERVER_VERSION", "M3_STOCK_VERIFIED_VERSION")?,
            atomic_acl: match value("SEARCH_REQUIRE_ATOMIC_ACL")?.as_deref() {
                Some("1" | "true") => true,
                None | Some("0" | "false") => false,
                _ => return Err(InvalidConfig),
            },
            wan: match alias("SEARCH_PROFILE", "M3_DEPLOYMENT_PROFILE")?.as_deref() {
                Some("wan") => true,
                None | Some("lan") => false,
                _ => return Err(InvalidConfig),
            },
        };
        if config.index.is_some() != config.state.is_some()
            || config.index.is_some() && config.index == config.state
        {
            return Err(InvalidConfig);
        }
        Ok(config)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Ids,
    Legacy,
    Passthrough,
}
#[derive(Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub upstream: Uri,
    pub subsonic: Mode,
    pub native: Mode,
    pub request_timeout: Duration,
    pub shutdown_timeout: Duration,
    pub enhancement_timeout: Duration,
    pub strip_auth_headers: Vec<HeaderName>,
}
#[derive(Debug)]
pub struct InvalidConfig;
impl Default for Config {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 4533)),
            upstream: Uri::from_static("http://127.0.0.1:14533"),
            subsonic: Mode::Ids,
            native: Mode::Ids,
            request_timeout: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(30),
            enhancement_timeout: Duration::from_secs(5),
            strip_auth_headers: ["remote-user", "x-forwarded-user", "x-auth-request-user"]
                .map(HeaderName::from_static)
                .into(),
        }
    }
}
fn value(key: &str) -> Result<Option<String>, InvalidConfig> {
    match env::var(key) {
        Ok(raw) => Ok(Some(raw).filter(|raw| !raw.trim().is_empty())),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(InvalidConfig),
    }
}
fn mode(key: &str) -> Result<Mode, InvalidConfig> {
    match value(key)?.as_deref() {
        None | Some("ids") => Ok(Mode::Ids),
        Some("legacy") => Ok(Mode::Legacy),
        Some("passthrough") => Ok(Mode::Passthrough),
        _ => Err(InvalidConfig),
    }
}
fn duration(key: &str, default: Duration) -> Result<Duration, InvalidConfig> {
    let Some(raw) = value(key)? else {
        return Ok(default);
    };
    Duration::try_from_secs_f64(raw.parse().map_err(|_| InvalidConfig)?).map_err(|_| InvalidConfig)
}
impl Config {
    pub fn from_env() -> Result<Self, InvalidConfig> {
        let mut config = Self {
            native: mode("NATIVE_SEARCH_MODE")?,
            subsonic: mode("SUBSONIC_SEARCH_MODE")?,
            ..Self::default()
        };
        if let Some(raw) = value("LISTEN_ADDR")? {
            config.listen = raw.parse().map_err(|_| InvalidConfig)?;
        }
        if let Some(raw) = setting("NAVIDROME_URL")? {
            if raw.contains('#') {
                return Err(InvalidConfig);
            }
            config.upstream = raw.parse().map_err(|_| InvalidConfig)?;
        }
        if let Some(raw) = value("STRIP_AUTH_HEADERS")? {
            let headers = raw
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::parse)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| InvalidConfig)?;
            if !headers.is_empty() {
                config.strip_auth_headers = headers;
            }
        }
        config.request_timeout = duration("REQUEST_TIMEOUT_SECONDS", config.request_timeout)?;
        if let Some(raw) = value("SHUTDOWN_TIMEOUT_MS")? {
            config.shutdown_timeout =
                Duration::from_millis(raw.parse().map_err(|_| InvalidConfig)?);
        }
        config.enhancement_timeout = duration(
            "SEARCH_ENHANCEMENT_TIMEOUT_SECONDS",
            config.enhancement_timeout,
        )?;
        config.validate()?;
        Ok(config)
    }
    pub(crate) fn validate(&self) -> Result<(), InvalidConfig> {
        if !matches!(self.upstream.scheme_str(), Some("http" | "https"))
            || self.upstream.host().is_none_or(str::is_empty)
            || self
                .upstream
                .authority()
                .is_some_and(|host| host.as_str().contains('@'))
            || self.upstream.query().is_some()
            || [
                self.request_timeout,
                self.enhancement_timeout,
                self.shutdown_timeout,
            ]
            .iter()
            .any(|duration| {
                duration.is_zero() || std::time::Instant::now().checked_add(*duration).is_none()
            })
        {
            return Err(InvalidConfig);
        }
        Ok(())
    }
}
