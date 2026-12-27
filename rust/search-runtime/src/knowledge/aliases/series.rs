use super::text::*;
use std::{
    collections::{HashMap, HashSet},
    sync::LazyLock,
};
static SERIES: LazyLock<HashMap<String, Vec<String>>> = LazyLock::new(|| {
    let mut map = HashMap::new();
    for group in serde_json::from_str::<Vec<Vec<String>>>(include_str!("series.json")).unwrap() {
        for name in &group {
            map.insert(key(name), group.clone());
        }
    }
    map
});
// Python str.isalnum uses letters and numbers. Rust also admits some marks.
// Generate alternating inclusive starts and exclusive ends with Python 3.11:
// print([i for i in range(1, 0x110000) if chr(i).isalnum() != chr(i-1).isalnum()])
fn python_alnum(c: char) -> bool {
    static BOUNDS: LazyLock<Vec<u32>> =
        LazyLock::new(|| serde_json::from_str(include_str!("isalnum.json")).unwrap());
    BOUNDS.partition_point(|&bound| bound <= c as u32) % 2 == 1
}
pub fn work_queries(query: &str) -> Vec<String> {
    let k = key(query);
    let mut names = SERIES.get(&k).cloned().unwrap_or_default();
    if names.is_empty() {
        let q = normalize(query);
        if let Some(rest) = ["高达", "高達", "ガンダム", "gundam"]
            .iter()
            .find_map(|p| q.strip_prefix(p))
        {
            let suffix = if rest.chars().count() == 2 {
                rest
            } else {
                rest.trim_start()
            };
            if (2..=80).contains(&suffix.chars().count())
                && suffix.chars().all(|c| c == ' ' || python_alnum(c))
            {
                let upper = suffix.to_uppercase();
                names.extend(
                    ["机动战士高达", "機動戦士ガンダム", "Gundam "].map(|p| format!("{p}{upper}")),
                );
            }
        }
    }
    names.retain(|n| key(n) != k);
    names
}
pub fn distinctive(name: &str) -> bool {
    let k = key(name);
    !matches!(
        k.as_str(),
        "高达" | "高達" | "ガンダム" | "轨迹" | "軌跡" | "gundam" | "final"
    ) && (3..=256).contains(&k.chars().count())
        && (!k.is_ascii() || k.len() >= 5)
}
fn edition(s: &str) -> Option<&str> {
    if let Some(v) = s.strip_suffix('季') {
        let stem =
            v.trim_end_matches(|c: char| c.is_ascii_digit() || "一二三四五六七八九十".contains(c));
        if stem != v {
            return stem.strip_suffix('第');
        }
    }
    for tail in [
        "オリジナルサウンドトラック",
        "オリジナル・サウンドトラック",
        "オリジナル サウンドトラック",
        "リロード",
    ] {
        if let Some(v) = s.strip_suffix(tail) {
            return Some(v);
        }
    }
    let season = s.trim_end_matches(decimal);
    let (v, tails): (&str, &[&str]) = if season != s {
        (season.trim_end(), &["season"])
    } else {
        (
            s,
            &[
                "evolution",
                "ost",
                "original soundtrack",
                "memorial edition",
                "vengeance",
                "reload",
            ],
        )
    };
    for tail in tails {
        if let Some((head, end)) = v.split_at_checked(v.len().saturating_sub(tail.len())) {
            if end.eq_ignore_ascii_case(tail) && !head.ends_with(|c: char| c.is_ascii_alphabetic())
            {
                return Some(head);
            }
        }
    }
    None
}
fn prefix(s: &str) -> &str {
    for p in [
        "机动战士",
        "機動戦士",
        "機動戰士",
        "新机动战记",
        "新機動戦記",
        "英雄传说",
        "英雄伝説",
        "剧场版",
        "劇場版",
        "电影",
        "映画",
        "名侦探",
        "新世纪",
    ] {
        if let Some(v) = s.strip_prefix(p) {
            return v.trim_start();
        }
    }
    if s.get(..18)
        .is_some_and(|v| v.eq_ignore_ascii_case("mobile suit gundam"))
        && !s[18..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
    {
        return &s[12..];
    }
    s
}
fn number(s: &str) -> Option<String> {
    let roman = "I II III IV V VI VII VIII IX X XI XII XIII XIV XV XVI";
    let head = s.trim_end_matches(|c: char| c.is_ascii_digit());
    if head != s {
        let tail = s.strip_prefix(head)?;
        if tail.starts_with('0') || head.ends_with(decimal) {
            return None;
        }
        let n = tail.parse::<usize>().ok()?;
        return Some(format!("{head}{}", roman.split_whitespace().nth(n - 1)?));
    }
    let head = s.trim_end_matches(['I', 'V', 'X']);
    if head.ends_with(|c: char| c.is_ascii_alphabetic()) {
        return None;
    }
    let n = roman
        .split_whitespace()
        .position(|r| r == &s[head.len()..])?;
    Some(format!("{head}{}", n + 1))
}
pub fn short_names(title: &str) -> Vec<String> {
    let normalized = nfkc(title);
    let mut base = trim(&normalized);
    while let Some(short) = edition(base) {
        base = short
            .trim_end()
            .trim_end_matches([' ', ':', '-', '〜', '~'])
    }
    let mut stems = vec![base];
    if let Some((l, r)) = base.split_once(':') {
        let han = |v: &str| v.chars().filter(|c| ('一'..='鿿').contains(c)).count();
        if han(l) >= 3 || l.chars().filter(char::is_ascii_alphabetic).count() >= 5 {
            stems.push(trim(l))
        }
        if han(r) >= 4 {
            stems.push(trim(r))
        }
    }
    let mut choices = vec![];
    for stem in stems {
        let compact = stem.replace(|c| "☆★△!?·・「」『』:〜~".contains(c), "");
        let compact = trim(&compact);
        let stripped = prefix(compact);
        let forms = [stem, compact, stripped];
        choices.extend(forms.map(str::to_owned));
        if let Some(v) = stripped.strip_prefix("ガンダム").filter(|s| !s.is_empty()) {
            choices.push(format!("高达{}", trim(v)));
        }
        for (i, v) in forms.iter().enumerate() {
            if forms[..i].contains(v) {
                continue;
            }
            if let Some(group) = SERIES.get(&key(v)) {
                choices.extend(group.iter().cloned())
            }
            choices.extend(number(v));
        }
    }
    let mut seen = HashSet::new();
    choices
        .into_iter()
        .filter(|v| v != title && seen.insert(v.clone()) && distinctive(v))
        .take(32)
        .collect()
}
