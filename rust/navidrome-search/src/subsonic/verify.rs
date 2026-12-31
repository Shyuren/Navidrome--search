use super::*;
pub struct Approval {
    pub shape: String,
    pub display: String,
    pub aliases: Vec<String>,
}
pub(super) struct Verified {
    pub kind: Kind,
    pub accepted: Option<(usize, Accepted)>,
    pub weak: bool,
    pub unproven_extension: bool,
    pub(super) row: Obj,
}
pub(super) fn valid(s: &str) -> bool {
    !s.is_empty() && s.chars().count() <= 255 && !s.chars().any(char::is_control)
}
fn fold(s: &str) -> String {
    s.to_lowercase().replace('ß', "ss").replace('ς', "σ")
}
pub(super) fn project(
    raw: &str,
    kind: Kind,
    term: &str,
    approval: Option<&Approval>,
) -> Flow<String> {
    require(!raw.trim().is_empty() && raw.len() <= 4096)?;
    if clean(raw) {
        return Ok(raw.into());
    }
    let a = approval.ok_or(Unsafe)?;
    let value = match (kind, a.shape.as_str()) {
        (Song, "private") => {
            let (prefix, tail) = raw.rsplit_once(' ').ok_or(Unsafe)?;
            let (key, secret) = tail.split_once(':').ok_or(Unsafe)?;
            require(
                !prefix.is_empty()
                    && !prefix.contains([':', '='])
                    && !raw.chars().any(char::is_control)
                    && matches!(key.to_ascii_lowercase().as_str(), "token" | "password")
                    && !secret.is_empty()
                    && !secret.contains([':', '=', ';', '&'])
                    && !secret.contains(char::is_whitespace),
            )?;
            let names: Vec<_> = std::iter::once(&a.display).chain(&a.aliases).collect();
            require(names.iter().all(|n| safe(n)) && names.iter().any(|n| fold(n) == fold(term)))?;
            a.display.clone()
        }
        (Song, "lead92") => raw
            .strip_prefix('\u{92}')
            .filter(|x| !x.starts_with(char::is_whitespace))
            .ok_or(Unsafe)?
            .into(),
        _ => {
            let marker = match (kind, a.shape.as_str()) {
                (Song, "inner10x3") => "\x10\x10\x10",
                (Song, "inner8d-space") => "\u{8d} ",
                (Song, "inner92") => "\u{92}",
                (Album, "space-90") => " \u{90}",
                _ => return Err(Unsafe),
            };
            let (l, r) = raw.split_once(marker).ok_or(Unsafe)?;
            require(
                safe(l)
                    && safe(r)
                    && !l.ends_with(char::is_whitespace)
                    && !r.starts_with(char::is_whitespace),
            )?;
            format!("{l} {r}")
        }
    };
    require(safe(&value))?;
    Ok(value)
}
fn field(kind: Kind, key: &str) -> bool {
    matches!(key, "id" | "starred" | "userRating")
        || kind != Song && key == "name"
        || kind != Artist
            && matches!(
                key,
                "artist" | "artistId" | "created" | "year" | "genre" | "duration" | "playCount"
            )
        || kind == Song
            && matches!(
                key,
                "title"
                    | "album"
                    | "albumId"
                    | "isDir"
                    | "size"
                    | "track"
                    | "contentType"
                    | "suffix"
                    | "bitRate"
                    | "discNumber"
                    | "type"
            )
}
impl Verified {
    pub fn song_id(&self) -> Option<&str> {
        if self.kind != Song {
            return None;
        }
        self.row.get("id")?.string()
    }
    pub fn check_caller(&self, c: &Caller) -> Flow<()> {
        self.row.values().try_for_each(|v| c.check_projected(v))
    }
}
const LIBRARY_KEYS: [&str; 3] = ["musicFolderId", "libraryId", "library_id"];

// Recall already scoped the hit. An ID alone cannot bind a relation in another library.
pub(super) fn check_libraries(row: &Obj, library: &str) -> Flow<()> {
    fn nested(value: &V, library: &str) -> Flow<()> {
        match value {
            V::Obj(m) => check_libraries(m, library),
            V::Array(a) => a.iter().try_for_each(|v| nested(v, library)),
            _ => Ok(()),
        }
    }
    for k in [
        "libraryIds",
        "libraries",
        "musicFolderIds",
        "library_ids",
        "library",
    ] {
        require(!row.contains_key(k))?
    }
    for k in LIBRARY_KEYS {
        if let Some(v) = row.get(k) {
            require(v.text() == Some(library))?
        }
    }
    row.values().try_for_each(|v| nested(v, library))
}
pub(super) fn has_library_evidence(row: &Obj) -> bool {
    LIBRARY_KEYS.iter().any(|key| row.contains_key(*key))
}
// Relation IDs may be JSON unsigned integers. Never grant a role from a
// display name, a boolean, or a floating-point spelling of an ID.
fn relation_id(v: &V) -> Option<&str> {
    match v {
        V::Atom(n) if n.bytes().all(|b| b.is_ascii_digit()) => Some(n.as_str()),
        _ => v.string(),
    }
    .filter(|id| valid(id) && !id.trim().is_empty())
}
pub(super) fn verify(
    runtime: &impl Runtime,
    stamp: &ReadStamp,
    s: &Spec,
    c: &Candidate,
    mut row: Obj,
    infer: bool,
    refs: &mut Vec<EntityRef>,
) -> Flow<Verified> {
    let hit = &c.hit;
    let key = &hit.key;
    let kind = key.kind;
    require(row.get("id").and_then(V::string) == Some(&key.id))?;
    let library = || Verify(Metric::subsonic_502_verify_library);
    let title = || Verify(Metric::subsonic_502_verify_title);
    let instance_error = || Verify(Metric::subsonic_502_verify_instance);
    let relation = || Verify(Metric::subsonic_502_verify_relation);
    check_libraries(&row, &hit.library).map_err(|_| library())?;
    if let Some(v) = row.get("isDir") {
        require(v.text() == Some(if kind == Song { "false" } else { "true" }))?
    }
    let field_name = if kind == Song { "title" } else { "name" };
    let raw = row.get(field_name).and_then(V::string).ok_or_else(title)?;
    require(row.contains_key("musicFolderId") || infer && !raw.contains('\x10'))
        .map_err(|_| library())?;
    let mut instance = None;
    for field in ["instance", "instanceId"] {
        if let Some(value) = row.get(field) {
            let value = value
                .string()
                .filter(|value| valid(value) && !value.trim().is_empty())
                .ok_or_else(instance_error)?;
            require(instance.is_none_or(|previous| previous == value))
                .map_err(|_| instance_error())?;
            instance = Some(value);
        }
    }
    require(runtime.instance(stamp, &hit.library, key, instance)).map_err(|_| instance_error())?;
    let a = runtime.approval(stamp, &hit.library, key);
    let display = project(raw, kind, &s.query, a.as_ref()).map_err(|_| title())?;
    let repaired = raw != display;
    row.insert(field_name.into(), V::Str(display));
    refs.push(key.clone());
    for (k, target) in [
        ("albumId", Album),
        ("artistId", Artist),
        ("albumArtistId", Artist),
    ] {
        if row
            .get(k)
            .is_some_and(|v| v.string() == Some("") || matches!(v,V::Atom(s) if s=="null"))
        {
            row.remove(k);
            continue;
        }
        if let Some(v) = row.get(k) {
            let id = relation_id(v).ok_or_else(relation)?;
            refs.push(EntityRef {
                kind: target,
                id: id.into(),
            })
        }
    }
    if matches!(row.get("artists"),Some(V::Atom(s)) if s=="null") {
        row.remove("artists");
    }
    let mut roles = HashSet::new();
    for edge in array(&row, "artists").ok_or_else(relation)? {
        let e = edge.object().ok_or_else(relation)?;
        if let (Some(id), Some(role)) = (
            e.get("id").and_then(relation_id),
            e.get("role").and_then(V::string),
        ) {
            if matches!(
                role,
                "main" | "featured" | "album-artist" | "writer" | "artist"
            ) {
                roles.insert((id, role));
                refs.push(EntityRef {
                    kind: Artist,
                    id: id.into(),
                })
            }
        }
    }
    // Role and Lane aren't re-exported by search-runtime. Match only closed
    // enum names, never format evidence, keys or upstream values.
    let mut proof = vec![];
    let mut weak = true;
    for (i, e) in hit.evidence.iter().enumerate() {
        let role = format!("{:?}", e.role);
        let lane = format!("{:?}", e.lane);
        let authorized = match &e.related {
            None => {
                e.relation.is_none()
                    && (matches!(role.as_str(), "Title" | "Version")
                        || role == "Artist" && kind == Artist
                        || role == "Album" && kind == Album
                        || role == "Writer" && kind == Song && lane == "WorkKb")
            }
            Some(r) if e.relation.as_ref() != Some(&r.id) => return Err(relation()),
            Some(r) if r.kind == Album && kind == Song => {
                role == "Album" && row.get("albumId").and_then(relation_id) == Some(&r.id)
            }
            Some(r) if r.kind == Artist && kind != Artist => roles.contains(&(
                r.id.as_str(),
                match role.as_str() {
                    "Main" => "main",
                    "Featured" => "featured",
                    "AlbumArtist" => "album-artist",
                    "Writer" => "writer",
                    "Artist" => "artist",
                    _ => continue,
                },
            )),
            _ => false,
        };
        if authorized {
            proof.push(i as u64);
            weak &= lane == "Typo"
        }
    }
    let unproven_extension = c.index.is_none() && proof.is_empty();
    let accepted = c.index.map(|(p, hit)| {
        (
            p,
            Accepted {
                hit,
                proof,
                primary_complete: false,
            },
        )
    });
    let album = row
        .get("albumId")
        .and_then(relation_id)
        .map(|id| EntityRef {
            kind: Album,
            id: id.into(),
        });
    let mut public = Obj::new();
    for (k, mut v) in row {
        require(clean(&k)).map_err(|_| Verify(Metric::subsonic_502_verify_key))?;
        if !v.metadata() {
            let text = || Verify(Metric::subsonic_502_verify_text);
            // check_row already checked the raw URL for caller echoes. Discard
            // this capability here, never in the shared or fallback validator.
            if kind == Artist && k == "artistImageUrl" && v.string().is_some_and(artist_share_image)
            {
                continue;
            }
            if matches!(k.as_str(), "album" | "albums" | "sortAlbumName") {
                let a = runtime
                    .approval(stamp, &hit.library, album.as_ref().ok_or_else(text)?)
                    .ok_or_else(text)?;
                require(a.shape == "space-90" && clean(&a.display) && safe(&a.display))
                    .map_err(|_| text())?;
                if k != "album" {
                    continue;
                }
                v = V::Str(a.display)
            } else if repaired && k.starts_with("sort") {
                continue;
            } else {
                return Err(text());
            }
        }
        if field(kind, &k) && v.text().is_some() {
            public.insert(k, v);
        }
    }
    if kind == Song {
        public.insert("isDir".into(), V::Atom("false".into()));
    }
    if kind == Album && s.op == Endpoint::Search2 {
        let title = public.remove("name").ok_or(Unsafe)?;
        public.insert("title".into(), title);
        public.insert("isDir".into(), V::Atom("true".into()));
    }
    Ok(Verified {
        kind,
        row: public,
        weak,
        unproven_extension,
        accepted,
    })
}
// Recognize only Navidrome's signed artist thumbnail shape. No URL is fetched.
fn artist_share_image(url: &str) -> bool {
    let Some((host, image)) = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
        .and_then(|s| s.split_once("/share/img/"))
    else {
        return false;
    };
    let Some(token) = image.strip_suffix("?size=600") else {
        return false;
    };
    let mut parts = token.split('.');
    let mut segment = |len, prefix: &str| {
        parts.next().is_some_and(|part| {
            part.len() == len
                && part.starts_with(prefix)
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
    };
    safe(host)
        && !host.contains('@')
        && host.parse::<axum::http::uri::Authority>().is_ok()
        && segment(36, "eyJ")
        && segment(83, "eyJ")
        && segment(43, "")
        && parts.next().is_none()
}
pub(super) fn wire(json: bool, status: u16, bytes: impl Into<axum::body::Bytes>) -> Response {
    let bytes = bytes.into();
    Response::builder()
        .status(status)
        .header(
            "content-type",
            if json {
                "application/json"
            } else {
                "application/xml"
            },
        )
        .header("content-length", bytes.len())
        .header("cache-control", "private, no-store")
        .body(Body::from(bytes))
        .unwrap()
}
pub(super) fn failure(json: bool, meta: &Obj, status: u16, code: u32, message: &str) -> Response {
    let mut m = meta.clone();
    m.insert("status".into(), V::Str("failed".into()));
    m.insert(
        "error".into(),
        V::Obj(Obj::from([
            ("code".into(), V::Atom(code.to_string())),
            ("message".into(), V::Str(message.into())),
        ])),
    );
    wire(json, status, encode(m, json))
}
pub(super) fn render(s: &Spec, meta: &Obj, rows: Vec<Verified>) -> Flow<Response> {
    let mut m = meta.clone();
    m.insert("status".into(), V::Str("ok".into()));
    let mut groups = Obj::new();
    let term = fold(&s.query);
    for page in &s.pages {
        let mut seen = HashSet::new();
        let mut visible = vec![];
        for v in rows.iter().filter(|r| r.kind == page.kind) {
            let id = v.row.get("id").and_then(V::string).ok_or(Unsafe)?;
            if !seen.insert(id) {
                continue;
            }
            if s.legacy()
                && !["title", "artist", "album"].iter().any(|k| {
                    v.row
                        .get(*k)
                        .and_then(V::string)
                        .is_some_and(|x| fold(x).contains(&term))
                })
            {
                continue;
            }
            visible.push(V::Obj(v.row.clone()))
        }
        let key = if s.legacy() {
            groups.insert("totalHits".into(), V::Atom(visible.len().to_string()));
            groups.insert("offset".into(), V::Atom(page.offset.to_string()));
            "match"
        } else {
            name(page.kind)
        };
        groups.insert(
            key.into(),
            V::Array(
                visible
                    .into_iter()
                    .skip(page.offset)
                    .take(page.count)
                    .collect(),
            ),
        );
    }
    m.insert(
        match s.op {
            Endpoint::Search => "searchResult",
            Endpoint::Search2 => "searchResult2",
            _ => "searchResult3",
        }
        .into(),
        V::Obj(groups),
    );
    let body = encode(m, s.json);
    require(body.len() <= LIMIT)?;
    Ok(wire(s.json, 200, body))
}
