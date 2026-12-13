//! Offline longest-match tables. All offsets are original scalar indices.
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::LazyLock};
use unicode_normalization::char::{
    canonical_combining_class as class, compose, decompose_compatible,
};

pub(crate) const DATA: &str = include_str!("tables.json");
type Table = HashMap<&'static str, &'static str>;
static TABLES: LazyLock<[Table; 5]> = LazyLock::new(|| serde_json::from_str(DATA).unwrap());
static LENGTHS: LazyLock<Vec<usize>> = LazyLock::new(|| {
    TABLES
        .iter()
        .map(|t| t.keys().map(|s| s.len()).max().unwrap())
        .collect()
});
static WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[a-z]+").unwrap());
static TOKEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#""([^"]*)"|([^\s"]+)"#).unwrap());
pub type Span = (usize, usize);
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Term {
    pub text: String,
    pub span: Span,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Analysis {
    pub original: String,
    pub simple: String,
    pub spans: Vec<Span>,
    pub forms: Vec<(String, String)>,
    pub syllables: Vec<String>,
    pub tri: Vec<String>,
    pub segments: Vec<String>,
    pub initials: String,
}
pub fn han(c: char) -> bool {
    ('\u{3400}'..='\u{9fff}').contains(&c)
}
fn union(a: Span, b: Span) -> Span {
    (a.0.min(b.0), a.1.max(b.1))
}
fn normalize(s: &str) -> (String, Vec<Span>) {
    let mut decomposed = vec![];
    for (i, c) in s.chars().enumerate() {
        decompose_compatible(c, |x| decomposed.push((x, (i, i + 1))));
    }
    let mut start = 0;
    for i in 0..=decomposed.len() {
        if i == decomposed.len() || class(decomposed[i].0) == 0 {
            decomposed[start..i].sort_by_key(|v| class(v.0));
            start = i + 1;
        }
    }
    let mut composed: Vec<(char, Span)> = vec![];
    let mut starter = None::<usize>;
    let mut prev = 0;
    for (c, span) in decomposed {
        let k = class(c);
        if let Some(i) = starter {
            if prev == 0 || prev < k {
                if let Some(x) = compose(composed[i].0, c) {
                    composed[i] = (x, union(composed[i].1, span));
                    continue;
                }
            }
        }
        if k == 0 {
            starter = Some(composed.len())
        }
        prev = k;
        composed.push((c, span));
    }
    let mut text = String::new();
    let mut spans = vec![];
    let mut pending = None;
    for (c, span) in composed {
        if c.is_whitespace() || ('\x1c'..='\x1f').contains(&c) {
            if !text.is_empty() {
                pending = Some(union(pending.unwrap_or(span), span))
            }
            continue;
        }
        if let Some(p) = pending.take() {
            text.push(' ');
            spans.push(p)
        }
        let mut buf = [0; 4];
        let raw = &*c.encode_utf8(&mut buf);
        for x in TABLES[0].get(raw).copied().unwrap_or(raw).chars() {
            text.push(x);
            spans.push(span)
        }
    }
    (text, spans)
}
fn lookup(s: &str, n: usize) -> (&str, usize, bool) {
    for i in (1..=s.len().min(LENGTHS[n])).rev() {
        if let Some(v) = s.get(..i).and_then(|k| TABLES[n].get(k)) {
            return (v, i, true);
        }
    }
    let i = s.chars().next().unwrap().len_utf8();
    (&s[..i], i, false)
}
fn map(mut s: &str, spans: &[Span], n: usize) -> (String, Vec<Span>) {
    let mut out = String::new();
    let mut offsets = vec![];
    let mut i = 0;
    while !s.is_empty() {
        let (v, len, _) = lookup(s, n);
        let count = s[..len].chars().count();
        out.push_str(v);
        if count == v.chars().count() {
            offsets.extend_from_slice(&spans[i..i + count])
        } else {
            let span = spans[i..i + count].iter().copied().reduce(union).unwrap();
            offsets.extend(v.chars().map(|_| span))
        }
        i += count;
        s = &s[len..];
    }
    (out, offsets)
}
pub fn normalized(s: &str) -> String {
    normalize(s).0
}
pub fn compact(s: &str) -> String {
    s.replace(' ', "")
}
pub fn short(s: &str) -> String {
    s.chars().take(64).collect()
}
pub fn analyze(s: &str) -> Analysis {
    let (original, raw) = normalize(s);
    let (jp, offsets) = map(&original, &raw, 1);
    let (simple, spans) = map(&jp, &offsets, 2);
    let traditional = map(&original, &raw, 3).0;
    let mut segments = vec![];
    let mut word = String::new();
    for c in simple.chars().chain([' ']) {
        if !han(c) && c.is_alphanumeric() {
            word.push(c);
            continue;
        }
        if !word.is_empty() {
            segments.push(std::mem::take(&mut word))
        }
        if han(c) {
            segments.push(c.to_string())
        }
    }
    let mut rest = simple.as_str();
    let mut syllables = vec![];
    let mut parts = vec![];
    let mut initials = String::new();
    while !rest.is_empty() {
        let (v, len, known) = lookup(rest, 4);
        if known {
            for py in v.split_whitespace() {
                syllables.push(py.to_owned());
                parts.push(py.to_owned());
                initials.push_str(&py.chars().take(1).collect::<String>());
            }
            rest = &rest[len..];
        } else {
            let mut i = len;
            while i < rest.len() {
                let (_, k, found) = lookup(&rest[i..], 4);
                if found {
                    break;
                }
                i += k
            }
            let raw = &rest[..i];
            parts.push(raw.to_owned());
            syllables.extend(raw.chars().map(|x| x.to_string()));
            initials.push_str(&WORD.replace_all(raw, |m: &regex::Captures| m[0][..1].to_string()));
            rest = &rest[i..];
        }
    }
    let mut forms: Vec<(String, String)> = vec![];
    for (kind, value) in [
        ("original", &original),
        ("simplified", &simple),
        ("traditional", &traditional),
        ("segmented", &segments.join(" ")),
        ("pinyin", &parts.concat()),
        ("pinyin-syllables", &parts.join(" ")),
        ("initials", &initials),
    ] {
        let form = short(&normalize(value).0);
        for text in [form.clone(), compact(&form)] {
            if !text.is_empty() && forms.len() < 12 && !forms.iter().any(|(_, f)| *f == text) {
                forms.push((kind.into(), text))
            }
        }
    }
    let tri = compact(&simple)
        .chars()
        .collect::<Vec<_>>()
        .windows(3)
        .map(|v| v.iter().collect())
        .collect();
    Analysis {
        original,
        simple,
        spans,
        forms,
        syllables,
        tri,
        segments,
        initials,
    }
}
pub fn terms(q: &str) -> Vec<Term> {
    query_terms(q).0
}
pub(crate) fn query_terms(q: &str) -> (Vec<Term>, bool) {
    let (s, spans) = normalize(&q.chars().take(256).collect::<String>().replace('\0', " "));
    let mut result: Vec<_> = TOKEN
        .captures_iter(&s)
        .filter_map(|m| {
            let v = m.get(1).or_else(|| m.get(2))?;
            let text = v.as_str().trim();
            if !text.chars().any(char::is_alphanumeric) {
                return None;
            }
            let start = s[..v.start()].chars().count()
                + v.as_str().chars().take_while(|x| x.is_whitespace()).count();
            Some(Term {
                text: text.to_owned(),
                span: spans[start..start + text.chars().count()]
                    .iter()
                    .copied()
                    .reduce(union)?,
            })
        })
        .take(9)
        .collect();
    let truncated = result.len() > 8 || q.chars().nth(256).is_some();
    result.truncate(8);
    (result, truncated)
}
const PAIRS: [(&str, &str); 7] = [
    ("z", "zh"),
    ("c", "ch"),
    ("s", "sh"),
    ("n", "l"),
    ("an", "ang"),
    ("en", "eng"),
    ("in", "ing"),
];
pub fn fuzzy(s: &str) -> Vec<String> {
    let mut result = vec![];
    for (l, r) in PAIRS {
        for (a, b) in [(l, r), (r, l)] {
            for (i, _) in s.match_indices(a) {
                result.push(format!("{}{b}{}", &s[..i], &s[i + a.len()..]))
            }
        }
    }
    result
}
pub fn aligned(mut q: &str, a: &Analysis, fuzzy: bool) -> bool {
    if !a.simple.chars().any(han) {
        return false;
    }
    let mut used = false;
    for (c, py) in a.simple.chars().zip(&a.syllables) {
        if c == ' ' {
            continue;
        }
        if q.is_empty() {
            break;
        }
        if q.starts_with(han) {
            if let Some(s) = q.strip_prefix(c) {
                q = s;
                continue;
            }
            return false;
        }
        let mut options = vec![py.clone()];
        if fuzzy && !used {
            for (i, (l, r)) in PAIRS.iter().copied().enumerate() {
                for (x, y) in [(l, r), (r, l)] {
                    if i < 4 {
                        if let Some(t) = py.strip_prefix(x) {
                            if x.len() > y.len() || !py.starts_with(y) {
                                options.push(format!("{y}{t}"))
                            }
                        }
                    } else if let Some(t) = py.strip_suffix(x) {
                        options.push(format!("{t}{y}"))
                    }
                }
            }
        }
        let Some(best) = options
            .iter()
            .filter(|v| q.starts_with(v.as_str()))
            .max_by_key(|v| v.len())
        else {
            return false;
        };
        used |= best != py;
        q = &q[best.len()..];
    }
    q.is_empty() && used == fuzzy
}
