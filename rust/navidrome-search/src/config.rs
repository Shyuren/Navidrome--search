use axum::http::{HeaderName, Uri};
use search_runtime::knowledge::aliases::AliasConfig;
use std::{
    collections::BTreeSet,
    env,
    fs::{self, File},
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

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
    pub log_level: LogLevel,
    pub search_log: Option<crate::search_log::Config>,
    pub rebind: Option<PathBuf>,
}

#[derive(Default)]
pub struct SyncConfig {
    pub db: Option<PathBuf>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub interval: Option<Duration>,
    pub mode: &'static str,
}
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum LogLevel {
    Off,
    Error,
    #[default]
    Info,
}

struct Settings<F>(F);
impl<F: Fn(&str) -> Result<Option<String>, InvalidConfig>> Settings<F> {
    fn get(&self, short: &str, legacy: &[&str]) -> Result<Option<String>, InvalidConfig> {
        self.read(short, legacy, false)
    }
    fn read(
        &self,
        short: &str,
        legacy: &[&str],
        strict: bool,
    ) -> Result<Option<String>, InvalidConfig> {
        if let Some(v) = (self.0)(&format!("SONARA_{short}"))? {
            return Ok(Some(v));
        }
        for key in legacy {
            let short = key
                .strip_prefix("NAVIDROME_")
                .or_else(|| key.strip_prefix("SEARCH_"))
                .unwrap_or(key);
            for suffix in [*key, short] {
                if let Some(v) = (self.0)(&format!("SONARA_{suffix}"))? {
                    return Ok(Some(v));
                }
            }
        }
        let mut selected = None;
        for key in legacy {
            if let Some(v) = (self.0)(key)? {
                if !strict {
                    return Ok(Some(v));
                }
                if selected.as_ref().is_some_and(|old| old != &v) {
                    return Err(InvalidConfig);
                }
                selected = Some(v);
            }
        }
        Ok(selected)
    }
    fn listen(&self, compatibility: bool) -> Result<SocketAddr, InvalidConfig> {
        if let Some(addr) = self.get("LISTEN_ADDR", &[])? {
            return addr.parse().map_err(|_| InvalidConfig);
        }
        let mut addr = self
            .get("LISTEN_ADDR", &["LISTEN_ADDR"])?
            .map(|addr| addr.parse().map_err(|_| InvalidConfig))
            .transpose()?
            .unwrap_or(SocketAddr::from((
                [127, 0, 0, 1],
                if compatibility { 4533 } else { 4534 },
            )));
        if let Some(port) = self.get("PORT", &[])? {
            addr.set_port(port.parse().map_err(|_| InvalidConfig)?);
        }
        Ok(addr)
    }
}
pub(crate) fn setting(short: &str, legacy: &[&str]) -> Result<Option<String>, InvalidConfig> {
    Settings(value).get(short, legacy)
}

// Detection only reads the header and checks that both WAL companions exist.
// Opening SQLite before that check could require creating a companion.
fn usable_db(path: &Path) -> bool {
    let Ok(path) = path.canonicalize() else {
        return false;
    };
    let regular = |path: &Path| fs::symlink_metadata(path).is_ok_and(|m| m.is_file());
    let mut header = [0; 20];
    regular(&path)
        && File::open(&path)
            .and_then(|mut f| f.read_exact(&mut header))
            .is_ok()
        && &header[..16] == b"SQLite format 3\0"
        && header[18..20] == [2, 2]
        && ["-wal", "-shm"].into_iter().all(|suffix| {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            let path = Path::new(&name);
            regular(path) && File::open(path).is_ok()
        })
}
impl SyncConfig {
    fn read(
        settings: &Settings<impl Fn(&str) -> Result<Option<String>, InvalidConfig>>,
        has_url: bool,
        compatibility: bool,
    ) -> Result<Self, InvalidConfig> {
        let get = |key, legacy: &[&str]| settings.get(key, legacy);
        let db = get("DB_PATH", &["NAVIDROME_DB_PATH"])?.map(PathBuf::from);
        let user = get("SYNC_USER", &["NAVIDROME_SYNC_USER", "NAVIDROME_USER"])?;
        let password = get("SYNC_PASS", &["NAVIDROME_SYNC_PASS", "NAVIDROME_PASSWORD"])?;
        let api = user.is_some() && password.is_some() && has_url;
        let database = || db.as_deref().is_some_and(usable_db);
        let requested = get("SYNC_MODE", &["SEARCH_SYNC_MODE"])?;
        let mode = match requested.as_deref() {
            Some("db") if database() => "db",
            Some("api") if api => "api",
            Some("off") if has_url => "off",
            None | Some("auto") if database() => "db",
            None | Some("auto") if api => "api",
            None if compatibility
                && has_url
                && db.is_none()
                && user.is_none()
                && password.is_none() =>
            {
                "off"
            }
            _ => return Err(InvalidConfig),
        };
        let interval = get(
            "POLL_SECONDS",
            &["SEARCH_POLL_SECONDS", "SEARCH_SYNC_INTERVAL_SECONDS"],
        )?
        .map(|raw| {
            raw.parse::<u64>()
                .ok()
                .filter(|seconds| (1..=86400).contains(seconds))
                .map(Duration::from_secs)
                .ok_or(InvalidConfig)
        })
        .transpose()?;
        Ok(Self {
            db: db.filter(|_| mode == "db"),
            user,
            password,
            interval,
            mode,
        })
    }
}
impl RuntimeConfig {
    pub fn from_env() -> Result<Self, InvalidConfig> {
        Self::for_binary(false)
    }
    pub fn for_binary(compatibility: bool) -> Result<Self, InvalidConfig> {
        Self::read(&Settings(value), compatibility)
    }
    pub fn listen_for_binary(compatibility: bool) -> Result<SocketAddr, InvalidConfig> {
        Settings(value).listen(compatibility)
    }
    fn read(
        settings: &Settings<impl Fn(&str) -> Result<Option<String>, InvalidConfig>>,
        compatibility: bool,
    ) -> Result<Self, InvalidConfig> {
        let get = |key, legacy: &[&str]| settings.get(key, legacy);
        let alias = |key, legacy: &[&str]| settings.read(key, legacy, true);
        let url = get("URL", &["NAVIDROME_URL"])?;
        let http = Config::read(settings, compatibility, url.as_deref())?;
        let libraries =
            alias("LIBRARY_IDS", &["SEARCH_LIBRARY_IDS", "M3_LIBRARY_IDS"])?.unwrap_or_default();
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
        let bindings = alias(
            "WORK_KB_BINDINGS_PATH",
            &["WORK_KB_BINDINGS_PATH", "WORK_KB_BINDINGS"],
        )?
        .map(Into::into);
        let sync = SyncConfig::read(settings, url.is_some(), compatibility)?;
        let mut state = get("STATE_DIR", &["SEARCH_STATE_DIR"])?.map(PathBuf::from);
        if state.is_none() && sync.mode != "off" {
            state = Some("./sonara-state".into());
        }
        let index = get("INDEX_DIR", &["SEARCH_INDEX_DIR"])?
            .map(PathBuf::from)
            .or_else(|| state.as_ref().map(|root| root.join("index")));
        let config = Self {
            sync,
            http,
            index,
            state,
            bindings,
            aliases: AliasConfig {
                directory: get("ALIASES_DIR", &["SEARCH_ALIASES_DIR"])?.map(Into::into),
                custom: get(
                    "CUSTOM_ALIASES_PATH",
                    &["CUSTOM_ALIASES_PATH", "QUERY_ALIASES_PATH"],
                )?
                .map(Into::into),
                work_root: get("WORK_KB_DIR", &["WORK_KB_SNAPSHOT_DIR"])?.map(Into::into),
                kb_version: get("WORK_KB_VERSION", &["WORK_KB_VERSION"])?,
            },
            log_level: match get("LOG_LEVEL", &[])?.as_deref() {
                None | Some("info") => LogLevel::Info,
                Some("warn" | "error") => LogLevel::Error,
                Some("off") => LogLevel::Off,
                _ => return Err(InvalidConfig),
            },
            search_log: crate::search_log::Config::from_values(
                get("SEARCH_LOG_PATH", &[]).ok().flatten(),
                get("SEARCH_LOG_MAX_BYTES", &[]).ok().flatten(),
            ),
            rebind: get("REBIND_DIR", &[])?.map(Into::into),
            libraries,
            stock_version: alias(
                "SERVER_VERSION",
                &["NAVIDROME_SERVER_VERSION", "M3_STOCK_VERIFIED_VERSION"],
            )?,
            atomic_acl: match get("REQUIRE_ATOMIC_ACL", &["SEARCH_REQUIRE_ATOMIC_ACL"])?.as_deref()
            {
                Some("1" | "true") => true,
                None | Some("0" | "false") => false,
                _ => return Err(InvalidConfig),
            },
            wan: match alias("PROFILE", &["SEARCH_PROFILE", "M3_DEPLOYMENT_PROFILE"])?.as_deref() {
                Some("wan") => true,
                None | Some("lan") => false,
                _ => return Err(InvalidConfig),
            },
        };
        if config.index.is_some() != config.state.is_some()
            || config.index.is_some() && config.index == config.state
            || config.rebind.is_some()
                && (config.sync.mode == "off" || config.aliases.work_root.is_none())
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
    pub allowlist_path: Option<PathBuf>,
    pub internal_web_token: Option<String>,
    pub beta_register_url: String,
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
            allowlist_path: None,
            internal_web_token: None,
            beta_register_url: "https://music.example.com/beta".into(),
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
fn mode(raw: Option<String>) -> Result<Mode, InvalidConfig> {
    match raw.as_deref() {
        None | Some("ids") => Ok(Mode::Ids),
        Some("legacy") => Ok(Mode::Legacy),
        Some("passthrough") => Ok(Mode::Passthrough),
        _ => Err(InvalidConfig),
    }
}
fn duration(raw: Option<String>, default: Duration) -> Result<Duration, InvalidConfig> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    Duration::try_from_secs_f64(raw.parse().map_err(|_| InvalidConfig)?).map_err(|_| InvalidConfig)
}
fn valid_authority(uri: &Uri) -> bool {
    let (Some(authority), Some(host)) = (uri.authority(), uri.host()) else {
        return false;
    };
    let Some(port) = authority.as_str().strip_prefix(host) else {
        return false;
    };
    if !port.is_empty() && (!port.starts_with(':') || uri.port_u16().is_none_or(|port| port == 0)) {
        return false;
    }
    if let Some(ip) = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
    {
        return ip.parse::<std::net::Ipv6Addr>().is_ok();
    }
    let host = host.strip_suffix('.').unwrap_or(host);
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|part| {
            !part.is_empty()
                && part.len() <= 63
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
}
impl Config {
    pub fn from_env() -> Result<Self, InvalidConfig> {
        let settings = Settings(value);
        Self::read(
            &settings,
            true,
            settings.get("URL", &["NAVIDROME_URL"])?.as_deref(),
        )
    }
    fn read(
        settings: &Settings<impl Fn(&str) -> Result<Option<String>, InvalidConfig>>,
        compatibility: bool,
        url: Option<&str>,
    ) -> Result<Self, InvalidConfig> {
        let get = |name| settings.get(name, &[name]);
        let mut config = Self {
            native: mode(get("NATIVE_SEARCH_MODE")?)?,
            subsonic: mode(get("SUBSONIC_SEARCH_MODE")?)?,
            listen: settings.listen(compatibility)?,
            internal_web_token: settings
                .get("INTERNAL_WEB_TOKEN", &[])?
                .filter(|v| !v.trim().is_empty()),
            allowlist_path: settings.get("ALLOWLIST_PATH", &[])?.map(PathBuf::from),
            ..Self::default()
        };
        if let Some(url) = settings.get("BETA_REGISTER_URL", &[])? {
            config.beta_register_url = url;
        }
        if let Some(raw) = url {
            if raw.contains('#') {
                return Err(InvalidConfig);
            }
            config.upstream = raw.parse().map_err(|_| InvalidConfig)?;
        }
        if let Some(raw) = get("STRIP_AUTH_HEADERS")? {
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
        config.request_timeout = duration(get("REQUEST_TIMEOUT_SECONDS")?, config.request_timeout)?;
        if let Some(raw) = get("SHUTDOWN_TIMEOUT_MS")? {
            config.shutdown_timeout =
                Duration::from_millis(raw.parse().map_err(|_| InvalidConfig)?);
        }
        config.enhancement_timeout = duration(
            settings.get(
                "ENHANCEMENT_TIMEOUT_SECONDS",
                &["SEARCH_ENHANCEMENT_TIMEOUT_SECONDS"],
            )?,
            config.enhancement_timeout,
        )?;
        config.validate()?;
        Ok(config)
    }
    pub(crate) fn validate(&self) -> Result<(), InvalidConfig> {
        if !matches!(self.upstream.scheme_str(), Some("http" | "https"))
            || !valid_authority(&self.upstream)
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

#[cfg(test)]
mod tests {
    use super::*;
    fn read(vars: &[(&str, &str)], compatibility: bool) -> Result<RuntimeConfig, InvalidConfig> {
        RuntimeConfig::read(
            &Settings(|key: &str| {
                Ok(vars
                    .iter()
                    .find(|(name, val)| *name == key && !val.trim().is_empty())
                    .map(|(_, val)| (*val).to_owned()))
            }),
            compatibility,
        )
    }

    #[test]
    fn internal_token_only_reads_nonblank_sonara_setting() {
        for (raw, expected) in [
            ("", None),
            ("   ", None),
            ("test-value", Some("test-value")),
        ] {
            let config = read(
                &[
                    ("SONARA_URL", "http://navidrome:4533"),
                    ("SONARA_SYNC_MODE", "off"),
                    ("SONARA_INTERNAL_WEB_TOKEN", raw),
                ],
                false,
            )
            .unwrap();
            assert_eq!(config.http.internal_web_token.as_deref(), expected);
        }
    }
    #[test]
    fn beta_settings_are_opt_in_and_use_the_default_registration_url() {
        let vars = [
            ("SONARA_URL", "http://navidrome:4533"),
            ("SONARA_SYNC_MODE", "off"),
        ];
        let defaults = read(&vars, false).unwrap().http;
        assert!(defaults.allowlist_path.is_none());
        assert_eq!(defaults.beta_register_url, "https://music.example.com/beta");

        let blank = [vars.as_slice(), &[("SONARA_ALLOWLIST_PATH", "")]].concat();
        assert!(read(&blank, false).unwrap().http.allowlist_path.is_none());

        let custom = [
            vars.as_slice(),
            &[
                ("SONARA_ALLOWLIST_PATH", "/test/beta.json"),
                ("SONARA_BETA_REGISTER_URL", "https://example.test/beta"),
            ],
        ]
        .concat();
        let custom = read(&custom, false).unwrap().http;
        assert_eq!(
            custom.allowlist_path.as_deref(),
            Some(Path::new("/test/beta.json"))
        );
        assert_eq!(custom.beta_register_url, "https://example.test/beta");
    }

    #[test]
    fn canonical_settings_override_legacy_aliases() {
        let runtime = read(
            &[
                ("SONARA_URL", "https://navidrome.example:10443"),
                ("NAVIDROME_URL", "bad"),
                ("SONARA_LISTEN_ADDR", "0.0.0.0:9000"),
                ("SONARA_PORT", "6000"),
                ("SONARA_STATE_DIR", "/sonara/data"),
                ("SEARCH_STATE_DIR", "/legacy"),
                ("SONARA_POLL_SECONDS", "11"),
                ("SEARCH_POLL_SECONDS", "21"),
                ("SONARA_WORK_KB_DIR", "/kb"),
                ("SONARA_CUSTOM_ALIASES_PATH", "/words.json"),
                ("SONARA_LOG_LEVEL", "off"),
                ("SONARA_SYNC_USER", "new-user"),
                ("NAVIDROME_SYNC_USER", "old-user"),
                ("NAVIDROME_SYNC_PASS", "secret"),
                ("SONARA_PROFILE", "lan"),
                ("SEARCH_PROFILE", "wan"),
                ("M3_DEPLOYMENT_PROFILE", "lan"),
            ],
            false,
        )
        .unwrap();
        assert_eq!(runtime.http.upstream.host(), Some("navidrome.example"));
        assert_eq!(runtime.http.listen.to_string(), "0.0.0.0:9000");
        assert_eq!(runtime.state, Some("/sonara/data".into()));
        assert_eq!(runtime.index, Some("/sonara/data/index".into()));
        assert_eq!(runtime.sync.interval, Some(Duration::from_secs(11)));
        assert_eq!(runtime.aliases.work_root, Some("/kb".into()));
        assert_eq!(runtime.aliases.custom, Some("/words.json".into()));
        assert!(runtime.log_level == LogLevel::Off && !runtime.wan);
        assert_eq!(runtime.sync.user.as_deref(), Some("new-user"));
        assert_eq!(runtime.sync.password.as_deref(), Some("secret"));
        let flags = Settings(|key: &str| {
            Ok(match key {
                "SONARA_M6_FIXTURE" => Some("new".into()),
                "M6_FIXTURE" | "M4_FIXTURE" => Some("legacy".into()),
                _ => None,
            })
        });
        assert_eq!(
            flags.get("M6_FIXTURE", &["M6_FIXTURE"]).unwrap().as_deref(),
            Some("new")
        );
        assert_eq!(
            flags.get("M4_FIXTURE", &["M4_FIXTURE"]).unwrap().as_deref(),
            Some("legacy")
        );
    }

    #[test]
    fn auto_uses_usable_wal_before_api_and_honors_explicit_mode() {
        let dir = std::env::temp_dir().join(format!("sonara-config-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());
        let path = dir.join("navidrome.db");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE songs (id TEXT);")
            .unwrap();
        let vars = [
            ("NAVIDROME_DB_PATH", path.to_str().unwrap()),
            ("NAVIDROME_URL", "http://[::1]:4533"),
            ("NAVIDROME_SYNC_USER", "account"),
            ("NAVIDROME_SYNC_PASS", "secret"),
        ];
        assert_eq!(read(&vars, false).unwrap().sync.mode, "db");
        let explicit_api = [vars.as_slice(), &[("SONARA_SYNC_MODE", "api")]].concat();
        let api = read(&explicit_api, false).unwrap().sync;
        assert_eq!(api.mode, "api");
        assert!(api.db.is_none());
        assert_eq!(read(&vars[..1], false).unwrap().sync.mode, "db");
        drop(db);
        assert_eq!(read(&vars, false).unwrap().sync.mode, "api");
        assert!(read(
            &[vars.as_slice(), &[("SONARA_SYNC_MODE", "db")]].concat(),
            false
        )
        .is_err());
    }

    #[test]
    fn invalid_or_ambiguous_configs_fail_closed() {
        assert!(read(&[], false).is_err());
        let url = ("NAVIDROME_URL", "http://navidrome:4533");
        assert!(read(&[url], false).is_err());
        assert_eq!(read(&[url], true).unwrap().sync.mode, "off");
        assert!(read(&[url, ("SONARA_SYNC_MODE", "auto")], true).is_err());
        let off = ("SONARA_SYNC_MODE", "off");
        assert!(read(
            &[
                url,
                off,
                ("SEARCH_PROFILE", "lan"),
                ("M3_DEPLOYMENT_PROFILE", "wan")
            ],
            false
        )
        .is_err());
        for url in [
            "ftp://navidrome",
            "http:///nothing",
            "http://account:secret@host",
            "http://bad%ZZ",
            "http://host:bad",
            "http://host:65536",
            "https://valid/?t=secret",
        ] {
            assert!(
                read(&[("SONARA_URL", url), off], false).is_err(),
                "bad URL accepted"
            );
        }
    }
}
