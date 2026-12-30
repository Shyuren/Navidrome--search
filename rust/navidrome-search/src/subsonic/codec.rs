//! Bounded, duplicate-rejecting protocol tree. Numbers retain their original JSON spelling.
use super::*;
use quick_xml::{events::Event, Reader};
use std::fmt::Write;
pub type Obj = BTreeMap<String, V>;
#[derive(Clone, PartialEq, Eq)]
pub enum V {
    Obj(Obj),
    Array(Vec<V>),
    Str(String),
    Atom(String),
}
impl V {
    pub fn object(&self) -> Option<&Obj> {
        if let Self::Obj(x) = self {
            Some(x)
        } else {
            None
        }
    }
    pub fn string(&self) -> Option<&str> {
        if let Self::Str(x) = self {
            Some(x)
        } else {
            None
        }
    }
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Str(x) | Self::Atom(x) if x != "null" || matches!(self, Self::Str(_)) => Some(x),
            _ => None,
        }
    }
    pub fn metadata(&self) -> bool {
        match self {
            Self::Str(x) => metadata_text(x),
            Self::Obj(m) => m.iter().all(|(k, v)| clean(k) && v.metadata()),
            Self::Array(a) => a.iter().all(V::metadata),
            _ => true,
        }
    }
    pub fn json(&self, out: &mut String) {
        match self {
            Self::Obj(m) => {
                out.push('{');
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        out.push(',')
                    }
                    quote(k, out);
                    out.push(':');
                    v.json(out)
                }
                out.push('}')
            }
            Self::Array(a) => {
                out.push('[');
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        out.push(',')
                    }
                    v.json(out)
                }
                out.push(']')
            }
            Self::Str(s) => quote(s, out),
            Self::Atom(s) => out.push_str(s),
        }
    }
}
fn quote(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c)
            }
            '\0'..='\x1f' => write!(out, "\\u{:04x}", c as u32).unwrap(),
            _ => out.push(c),
        }
    }
    out.push('"')
}
pub fn array<'a>(m: &'a Obj, k: &str) -> Option<&'a [V]> {
    match m.get(k) {
        None => Some(&[]),
        Some(V::Array(a)) => Some(a),
        _ => None,
    }
}
struct Json<'a> {
    s: &'a str,
    left: usize,
}
impl Json<'_> {
    fn ws(&mut self) {
        self.s = self.s.trim_start_matches([' ', '\n', '\t', '\r'])
    }
    fn take(&mut self, c: char) -> bool {
        if let Some(rest) = self.s.strip_prefix(c) {
            self.s = rest;
            true
        } else {
            false
        }
    }
    fn hex(&mut self) -> Option<u32> {
        let n = self.s.get(..4)?;
        if !n.bytes().all(|x| x.is_ascii_hexdigit()) {
            return None;
        }
        self.s = &self.s[4..];
        u32::from_str_radix(n, 16).ok()
    }
    fn string(&mut self) -> Option<String> {
        if !self.take('"') {
            return None;
        }
        let mut out = String::new();
        loop {
            let i = self.s.find(['"', '\\'])?;
            let part = &self.s[..i];
            if part.bytes().any(|b| b < 32) {
                return None;
            }
            out.push_str(part);
            self.s = &self.s[i..];
            if self.take('"') {
                return Some(out);
            }
            self.take('\\');
            let c = self.s.chars().next()?;
            self.take(c);
            out.push(match c {
                '"' | '\\' | '/' => c,
                'b' => '\x08',
                'f' => '\x0c',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'u' => {
                    let mut n = self.hex()?;
                    if (0xd800..=0xdbff).contains(&n) {
                        self.s = self.s.strip_prefix("\\u")?;
                        let lo = self.hex()?;
                        if !(0xdc00..=0xdfff).contains(&lo) {
                            return None;
                        }
                        n = 65536 + (n - 0xd800) * 1024 + lo - 0xdc00
                    }
                    char::from_u32(n)?
                }
                _ => return None,
            });
        }
    }
    fn digits(&mut self) -> Option<()> {
        let old = self.s;
        self.s = self.s.trim_start_matches(|c: char| c.is_ascii_digit());
        (old.len() > self.s.len()).then_some(())
    }
    fn value(&mut self, depth: usize) -> Option<V> {
        self.left = self.left.checked_sub(1)?;
        if depth > 32 {
            return None;
        }
        self.ws();
        if self.take('{') {
            let mut m = Obj::new();
            self.ws();
            if !self.take('}') {
                loop {
                    self.ws();
                    let k = self.string()?;
                    self.ws();
                    if !self.take(':') || m.insert(k, self.value(depth + 1)?).is_some() {
                        return None;
                    }
                    self.ws();
                    if self.take('}') {
                        break;
                    }
                    if !self.take(',') {
                        return None;
                    }
                }
            }
            return Some(V::Obj(m));
        }
        if self.take('[') {
            let mut a = vec![];
            self.ws();
            if !self.take(']') {
                loop {
                    a.push(self.value(depth + 1)?);
                    self.ws();
                    if self.take(']') {
                        break;
                    }
                    if !self.take(',') {
                        return None;
                    }
                }
            }
            return Some(V::Array(a));
        }
        if self.s.starts_with('"') {
            return self.string().map(V::Str);
        }
        for word in ["true", "false", "null"] {
            if let Some(rest) = self.s.strip_prefix(word) {
                self.s = rest;
                return Some(V::Atom(word.into()));
            }
        }
        let start = self.s;
        self.take('-');
        if !self.take('0') {
            self.digits()?
        }
        if self.take('.') {
            self.digits()?
        }
        if self.take('e') || self.take('E') {
            if !self.take('-') {
                self.take('+');
            }
            self.digits()?
        }
        let n = &start[..start.len() - self.s.len()];
        n.parse::<f64>()
            .ok()?
            .is_finite()
            .then(|| V::Atom(n.into()))
    }
}
fn repeated(parent: &str, k: &str) -> bool {
    match parent {
        "musicFolders" => k == "musicFolder",
        "resolve" => matches!(k, "musicFolderId" | "song" | "album" | "artist"),
        "artist" => matches!(k, "album" | "roles"),
        "album" => matches!(
            k,
            "song"
                | "genres"
                | "discTitles"
                | "releaseTypes"
                | "recordLabels"
                | "moods"
                | "artists"
        ),
        "song" => matches!(
            k,
            "isrc"
                | "genres"
                | "moods"
                | "artists"
                | "albumArtists"
                | "contributors"
                | "groupings"
                | "works"
                | "movements"
        ),
        "lyrics" | "structuredLyrics" => k == "line",
        "searchResult" => k == "match",
        "albumList" | "albumList2" => k == "album",
        "searchResult2" | "searchResult3" => matches!(k, "artist" | "album" | "song"),
        _ => false,
    }
}
pub(super) fn metadata_text(text: &str) -> bool {
    if text.contains(['\u{fffe}', '\u{ffff}']) {
        return false;
    }
    // The shared metadata validator rejects all controls. Map only XML 1.0
    // whitespace to spaces for that check and retain the original for echo checks.
    if text.contains(['\t', '\n', '\r']) {
        crate::native::metadata(&text.replace(['\t', '\n', '\r'], " "))
    } else {
        crate::native::metadata(text)
    }
}

fn xml(raw: &str) -> Option<Obj> {
    let mut r = Reader::from_str(raw);
    r.config_mut().expand_empty_elements = true;
    let mut stack: Vec<(String, Obj, String)> = vec![];
    let mut root = None;
    let mut left = 131072usize;
    loop {
        match r.read_event().ok()? {
            Event::Start(e) => {
                if stack.len() > 32 || root.is_some() {
                    return None;
                }
                left = left.checked_sub(1)?;
                let k = std::str::from_utf8(e.name().as_ref()).ok()?.to_owned();
                if k.contains(':') || k.contains("XInclude") || stack.is_empty() && k != ROOT {
                    return None;
                }
                let mut m = Obj::new();
                for a in e.attributes().with_checks(false) {
                    let a = a.ok()?;
                    left = left.checked_sub(1)?;
                    let key = std::str::from_utf8(a.key.as_ref()).ok()?;
                    if a.value.contains(&b'<') {
                        return None;
                    }
                    // XML 1.0 treats CRLF as one line break. Normalize literal
                    // whitespace before expanding references so &#9; stays a tab.
                    let raw = std::str::from_utf8(&a.value).ok()?;
                    let normalized;
                    let value = if raw.contains(['\t', '\r', '\n']) {
                        normalized = raw.replace("\r\n", " ").replace(['\t', '\r', '\n'], " ");
                        normalized.as_str()
                    } else {
                        raw
                    };
                    let value = quick_xml::escape::unescape(value).ok()?.into_owned();
                    if key.contains(':')
                        || key == "xmlns" && !stack.is_empty()
                        || value.contains('\x10')
                            && !(stack.len() == 1 && k == "song" && key == "title")
                        || m.insert(key.into(), V::Str(value)).is_some()
                    {
                        return None;
                    }
                }
                stack.push((k, m, String::new()))
            }
            Event::End(_) => {
                let (k, mut m, mut t) = stack.pop()?;
                // Entity events split text runs. Discard indentation only
                // after joining all fragments, never between references.
                if t.trim_matches([' ', '\t', '\r', '\n']).is_empty() {
                    t.clear();
                }
                if let Some((parent, p, _)) = stack.last_mut() {
                    let v = if k == "musicFolderId" && m.is_empty() {
                        V::Str(t)
                    } else {
                        if !metadata_text(&t) {
                            return None;
                        }
                        // Keep mixed content alongside attributes and children for fallback scanning.
                        if !t.is_empty() && m.insert("#text".into(), V::Str(t)).is_some() {
                            return None;
                        }
                        V::Obj(m)
                    };
                    if repeated(parent, &k) {
                        let V::Array(a) = p.entry(k).or_insert_with(|| V::Array(vec![])) else {
                            return None;
                        };
                        a.push(v)
                    } else if p.insert(k, v).is_some() {
                        return None;
                    }
                } else {
                    if !t.is_empty() {
                        return None;
                    }
                    root = Some(m)
                }
            }
            Event::Text(e) => {
                let t = e.decode().ok()?;
                if let Some((_, _, text)) = stack.last_mut() {
                    text.push_str(&t);
                } else if !t.trim_matches([' ', '\t', '\r', '\n']).is_empty() {
                    return None;
                }
            }
            Event::GeneralRef(e) => {
                let t = format!("&{};", e.decode().ok()?);
                stack
                    .last_mut()?
                    .2
                    .push_str(&quick_xml::escape::unescape(&t).ok()?)
            }
            Event::Decl(_) if stack.is_empty() && root.is_none() => (),
            Event::Eof if stack.is_empty() => return root,
            _ => return None,
        }
    }
}
pub(crate) fn json_tree(raw: &[u8]) -> Option<V> {
    let mut parser = Json {
        s: std::str::from_utf8(raw).ok()?,
        left: 131072,
    };
    let value = parser.value(0)?;
    parser.ws();
    parser.s.is_empty().then_some(value)
}
pub fn decode(raw: &[u8]) -> Option<Obj> {
    let s = std::str::from_utf8(raw).ok()?;
    if s.trim_start().starts_with('<') {
        if s.contains('\x10') {
            let (l, r) = s.split_once("\x10\x10\x10")?;
            let (_, title) = l.rsplit_once(" title=\"")?;
            if title.is_empty()
                || title.contains('"')
                || r.starts_with('"')
                || l.contains('\x10')
                || r.contains('\x10')
            {
                return None;
            }
        }
        let m = xml(s)?;
        if !s.contains('\x10')
            && m.get("song")
                .and_then(V::object)
                .and_then(|o| o.get("title"))
                .and_then(V::string)
                .is_some_and(|x| x.contains('\x10'))
        {
            return None;
        }
        if s.contains('\x10')
            && (!m
                .get("song")?
                .object()?
                .get("title")?
                .string()?
                .contains("\x10\x10\x10")
                || m.values().filter(|x| x.object().is_some()).count() != 1)
        {
            return None;
        }
        Some(m)
    } else {
        let mut j = Json { s, left: 131072 };
        let V::Obj(mut root) = j.value(0)? else {
            return None;
        };
        j.ws();
        if !j.s.is_empty() || root.len() != 1 {
            return None;
        }
        let V::Obj(m) = root.remove(ROOT)? else {
            return None;
        };
        Some(m)
    }
}
pub const ROOT: &str = "subsonic-response";
pub fn encode(mut root: Obj, json: bool) -> String {
    let mut out = String::new();
    if json {
        root.remove("xmlns");
        V::Obj(Obj::from([(ROOT.into(), V::Obj(root))])).json(&mut out)
    } else {
        node(ROOT, &root, &mut out)
    }
    out
}
// Only called with internally selected element and attribute names.
fn node(name: &str, m: &Obj, out: &mut String) {
    write!(out, "<{name}").unwrap();
    for (k, v) in m {
        if k == "#text" {
            continue;
        }
        if let Some(x) = v.text() {
            write!(
                out,
                " {k}=\"{}\"",
                quick_xml::escape::escape(x)
                    .replace("&apos;", "'")
                    .replace('\t', "&#09;")
                    .replace('\n', "&#10;")
                    .replace('\r', "&#13;")
            )
            .unwrap()
        }
    }
    out.push('>');
    if let Some(V::Str(t)) = m.get("#text") {
        out.push_str(&quick_xml::escape::escape(t));
    }
    for (k, v) in m {
        if !matches!(k.as_str(), "artist" | "album" | "song" | "match") {
            if let V::Array(values) = v {
                for value in values {
                    if let V::Obj(child) = value {
                        node(k, child, out)
                    }
                }
            }
        }
        if let V::Obj(o) = v {
            node(k, o, out)
        }
    }
    for k in ["artist", "album", "song", "match"] {
        if let Some(V::Array(a)) = m.get(k) {
            for v in a {
                if let Some(o) = v.object() {
                    node(k, o, out)
                }
            }
        }
    }
    write!(out, "</{name}>").unwrap()
}
