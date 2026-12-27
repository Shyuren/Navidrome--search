use super::{decode, Endpoint, HashMap, Mode, Pairs};

fn ws(input: &str) -> &str {
    input.trim_start_matches([' ', '\n', '\r', '\t'])
}
fn take(input: &mut &str, token: char) -> bool {
    let Some(rest) = ws(input).strip_prefix(token) else {
        return false;
    };
    *input = rest;
    true
}
fn hex(input: &mut &str) -> Option<u16> {
    let (digits, rest) = input.split_at_checked(4)?;
    *input = rest;
    if !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    u16::from_str_radix(digits, 16).ok()
}
fn string(input: &mut &str) -> Option<String> {
    take(input, '"').then_some(())?;
    let mut result = String::new();
    loop {
        let mut chars = input.chars();
        let next = chars.next()?;
        *input = chars.as_str();
        match next {
            '"' => return Some(result),
            '\\' => {
                let escape = chars.next()?;
                *input = chars.as_str();
                result.push(match escape {
                    '"' | '/' | '\\' => escape,
                    'b' => '\x08',
                    'f' => '\x0c',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'u' => {
                        let first = hex(input)?;
                        if (0xd800..=0xdbff).contains(&first) {
                            *input = input.strip_prefix("\\u")?;
                            char::decode_utf16([first, hex(input)?]).next()?.ok()?
                        } else {
                            char::from_u32(first.into())?
                        }
                    }
                    _ => return None,
                });
            }
            '\0'..='\x1f' => return None,
            other => result.push(other),
        }
    }
}

enum Value {
    Text(String),
    List(Vec<String>),
    Scalar(String),
}
fn value(input: &mut &str) -> Option<Value> {
    *input = ws(input);
    if input.starts_with('"') {
        return string(input).map(Value::Text);
    }
    if take(input, '[') {
        let mut list = Vec::new();
        if !take(input, ']') {
            loop {
                list.push(string(input)?);
                if take(input, ']') {
                    break;
                }
                take(input, ',').then_some(())?;
            }
        }
        return Some(Value::List(list));
    }
    let end = input.find([',', '}', ' ', '\r', '\n', '\t'])?;
    let (raw, rest) = input.split_at(end);
    *input = rest;
    let digits = raw.strip_prefix('-').unwrap_or(raw);
    (matches!(raw, "true" | "false" | "null")
        || (!digits.is_empty()
            && (digits == "0" || !digits.starts_with('0'))
            && digits.bytes().all(|byte| byte.is_ascii_digit())))
    .then(|| Value::Scalar(raw.to_owned()))
}
fn envelope(mut input: &str) -> Option<HashMap<String, Value>> {
    let mut fields = HashMap::new();
    take(&mut input, '{').then_some(())?;
    if !take(&mut input, '}') {
        loop {
            let key = string(&mut input)?;
            take(&mut input, ':').then_some(())?;
            fields.insert(key, value(&mut input)?);
            if take(&mut input, '}') {
                break;
            }
            take(&mut input, ',').then_some(())?;
        }
    }
    ws(input).is_empty().then_some(fields)
}
fn valid_id(id: &str) -> bool {
    id.trim().is_empty() || !id.chars().any(|ch| ch.is_ascii_control())
}
fn filter(key: &str) -> bool {
    matches!(
        key,
        "album_id" | "artist_id" | "year" | "genre_id" | "starred"
    )
}

pub(super) fn term(params: &Pairs, endpoint: Endpoint, mode: Mode) -> Option<String> {
    let strict = mode == Mode::Ids;
    let field = if endpoint == Endpoint::Song {
        "title"
    } else {
        "name"
    };
    let keys = [field, "q", "query"];
    let mut direct = HashMap::new();
    let mut library = None;
    for (key, raw) in params {
        let key = key.as_str();
        if strict {
            match key {
                "library_id" if library.replace(raw.clone()).is_none() => (),
                "id" if valid_id(raw) => (),
                "_start" | "_end" | "_sort" | "_order" | "_filters" | "filter" | "_filter"
                    if !direct.contains_key(key) => {}
                _ if keys.contains(&key) || filter(key) => (),
                _ => return None,
            }
        }
        direct.entry(key).or_insert(raw.as_str());
    }
    if strict {
        let page = |key, default| {
            direct
                .get(key)
                .copied()
                .unwrap_or(default)
                .trim()
                .parse::<u64>()
                .ok()
        };
        let sort = direct.get("_sort").copied();
        if page("_start", "0")? > page("_end", "20")?
            || sort.is_some_and(|key| ![field, "relevance", "id"].contains(&key))
            || direct
                .get("_order")
                .is_some_and(|order| sort.is_none() || !matches!(*order, "ASC" | "DESC"))
        {
            return None;
        }
    }
    let mut candidates = keys
        .iter()
        .filter_map(|key| direct.get(key).map(|term| (*key, Some(term.to_string()))))
        .collect::<Vec<_>>();
    for key in ["_filters", "filter", "_filter"] {
        let Some(raw) = direct.get(key) else { continue };
        let Some(mut data) = envelope(raw).or_else(|| envelope(&decode(raw, true).ok()?)) else {
            if strict {
                return None;
            }
            continue;
        };
        for name in keys {
            if let Some(item) = data.remove(name) {
                candidates.push((
                    name,
                    match item {
                        Value::Text(text) => Some(text),
                        _ => None,
                    },
                ));
            }
        }
        if strict {
            for (name, item) in data {
                match (name.as_str(), item) {
                    ("library_id", Value::Text(id) | Value::Scalar(id)) if library.is_none() => {
                        library = Some(id)
                    }
                    ("id", Value::Text(id)) if key == "_filters" && valid_id(&id) => (),
                    ("id", Value::List(ids))
                        if key == "_filters" && ids.iter().all(|id| valid_id(id)) => {}
                    (name, _) if filter(name) => (),
                    _ => return None,
                }
            }
        }
    }
    if library.is_some_and(|id| {
        !id.bytes().all(|byte| byte.is_ascii_digit()) || id.trim_start_matches('0').is_empty()
    }) {
        return None;
    }
    let mut terms = candidates.into_iter();
    let (key, raw) = terms.next()?;
    if strict && terms.any(|(other, _)| other != key || !direct.contains_key(key)) {
        return None;
    }
    let raw = raw?;
    let trimmed = raw.trim();
    let term = trimmed
        .strip_prefix('"')
        .and_then(|inner| inner.strip_suffix('"'))
        .unwrap_or(trimmed)
        .trim();
    (!term.is_empty() && (if strict { term } else { &raw }).chars().count() <= 256)
        .then(|| term.to_owned())
}
