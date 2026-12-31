//! Physical evidence comes exclusively from Native song rows or media_file.
//! Keep path identity case sensitive. Only the leaf/title comparison folds text.
use serde_json::Value;

pub(crate) fn parent(raw: &str) -> Option<String> {
    if raw.len() > 4096
        || raw.starts_with(['/', '\\'])
        || raw.ends_with(['/', '\\'])
        || raw.chars().any(char::is_control)
        || raw.as_bytes().get(1) == Some(&b':')
    {
        return None;
    }
    let mut parts = Vec::new();
    for component in raw.split(['/', '\\']) {
        match component {
            "." | "" => continue,
            ".." => return None,
            _ => parts.push(component),
        }
    }
    parts.pop()?;
    (!parts.is_empty()).then(|| parts.join("/"))
}

pub(crate) fn field<'a>(row: &'a Value, camel: &str, snake: &str) -> &'a Value {
    row.get(camel).unwrap_or(&row[snake])
}

pub(crate) fn image(row: &Value) -> &str {
    field(row, "imageHash", "image_hash")
        .as_str()
        .unwrap_or_default()
        .trim()
}

pub(crate) fn year(row: &Value) -> u64 {
    let min = field(row, "minYear", "min_year");
    let max = field(row, "maxYear", "max_year");
    let mut years = [min, max, &row["year"]]
        .into_iter()
        .filter(|v| !v.is_null())
        .map(|v| v.as_u64().unwrap_or_default());
    let first = years.next().unwrap_or_default();
    if years.all(|y| y == first) {
        first
    } else {
        0
    }
}
