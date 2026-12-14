//! Complete alias keys. No initials, fuzzy forms, substrings or Latin compaction.
//! Tables are the checked-in T-21 pypinyin/zhconv/casefold export also used by
//! analysis. Japanese Han readings must arrive as curated aliases: a character
//! conversion is never evidence of a Japanese pronunciation.
use regex::Regex;
use std::{collections::HashMap, sync::LazyLock};
use unicode_normalization::UnicodeNormalization;

type Table = HashMap<&'static str, &'static str>;
static TABLES: LazyLock<[Table; 5]> =
    LazyLock::new(|| serde_json::from_str(crate::analysis::DATA).expect("language tables"));
static LENGTHS: LazyLock<[usize; 5]> =
    LazyLock::new(|| std::array::from_fn(|n| TABLES[n].keys().map(|s| s.len()).max().unwrap_or(0)));
static PUNCTUATION: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\p{P}").unwrap());

fn mapped(mut input: &str, table: usize) -> String {
    let mut result = String::new();
    while !input.is_empty() {
        let found = (1..=input.len().min(LENGTHS[table])).rev().find_map(|n| {
            input
                .get(..n)
                .and_then(|s| TABLES[table].get(s).map(|v| (n, *v)))
        });
        if let Some((n, value)) = found {
            result.push_str(value);
            input = &input[n..];
        } else {
            let c = input.chars().next().unwrap();
            result.push(c);
            input = &input[c.len_utf8()..];
        }
    }
    result
}

pub(super) fn norm(input: &str) -> String {
    let folded = mapped(&input.nfkc().collect::<String>(), 0);
    let chars: Vec<_> = folded.chars().collect();
    let mut result = String::new();
    for (i, c) in chars.iter().copied().enumerate() {
        // Match T-21's optional syllabic n separator before punctuation folding.
        if matches!(c, '\'' | '’')
            && i > 0
            && chars[i - 1] == 'n'
            && chars.get(i + 1).is_some_and(|c| "aiueoy".contains(*c))
        {
            continue;
        }
        let mut buf = [0; 4];
        if c.is_whitespace()
            || matches!(c, '\u{1c}'..='\u{1f}')
            || (!matches!(c, '#' | '&') && PUNCTUATION.is_match(c.encode_utf8(&mut buf)))
        {
            if !result.is_empty() && !result.ends_with(' ') {
                result.push(' ');
            }
        } else {
            result.push(c);
        }
    }
    result.trim_end().to_owned()
}

fn kana(c: char) -> Option<&'static str> {
    const CHARS: &str = "あいうえおかきくけこさしすせそたちつてとなにぬねのはひふへほまみむめもやゆよらりるれろわをんがぎぐげござじずぜぞだぢづでどばびぶべぼぱぴぷぺぽゔぁぃぅぇぉ";
    const ROMAN: &[&str] = &[
        "a", "i", "u", "e", "o", "ka", "ki", "ku", "ke", "ko", "sa", "shi", "su", "se", "so", "ta",
        "chi", "tsu", "te", "to", "na", "ni", "nu", "ne", "no", "ha", "hi", "fu", "he", "ho", "ma",
        "mi", "mu", "me", "mo", "ya", "yu", "yo", "ra", "ri", "ru", "re", "ro", "wa", "o", "n",
        "ga", "gi", "gu", "ge", "go", "za", "ji", "zu", "ze", "zo", "da", "ji", "zu", "de", "do",
        "ba", "bi", "bu", "be", "bo", "pa", "pi", "pu", "pe", "po", "vu", "a", "i", "u", "e", "o",
    ];
    CHARS.chars().position(|k| k == c).map(|i| ROMAN[i])
}

fn pair(a: char, b: char) -> Option<String> {
    let special = match (a, b) {
        ('し', 'ぇ') => "she",
        ('ち', 'ぇ') => "che",
        ('じ', 'ぇ') => "je",
        ('て', 'ぃ') => "ti",
        ('で', 'ぃ') => "di",
        ('ふ', 'ぁ') => "fa",
        ('ふ', 'ぃ') => "fi",
        ('ふ', 'ぇ') => "fe",
        ('ふ', 'ぉ') => "fo",
        ('う', 'ぃ') => "wi",
        ('う', 'ぇ') => "we",
        ('う', 'ぉ') => "wo",
        _ => "",
    };
    if !special.is_empty() {
        return Some(special.into());
    }
    if !"きぎしじちにひびぴみり".contains(a) {
        return None;
    }
    let vowel = match b {
        'ゃ' => 'a',
        'ゅ' => 'u',
        'ょ' => 'o',
        _ => return None,
    };
    let stem = kana(a)?.trim_end_matches('i');
    Some(format!(
        "{stem}{}{vowel}",
        if "しじち".contains(a) { "" } else { "y" }
    ))
}

fn hepburn(input: &str) -> Option<String> {
    let chars: Vec<_> = input
        .chars()
        .filter(|c| *c != ' ')
        .map(|c| {
            if ('ァ'..='ヶ').contains(&c) {
                char::from_u32(c as u32 - 96).unwrap()
            } else {
                c
            }
        })
        .collect();
    let mut out = String::new();
    let mut double = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        if c == 'っ' {
            double = true;
            continue;
        }
        if c == 'ー' {
            let vowel = out.chars().last().filter(|c| "aiueo".contains(*c))?;
            out.push(vowel);
            continue;
        }
        let combined = chars.get(i).and_then(|next| pair(c, *next));
        let part = if let Some(combined) = combined {
            i += 1;
            combined
        } else {
            kana(c)?.to_owned()
        };
        if double {
            out.push(if part.starts_with("ch") {
                't'
            } else {
                part.chars().next()?
            });
            double = false;
        }
        out.push_str(&part);
    }
    (!double && !out.is_empty()).then_some(out)
}

pub(super) fn keys(input: &str) -> Vec<String> {
    keys_for(input, None)
}

pub(super) fn keys_for(input: &str, locale: Option<&str>) -> Vec<String> {
    let base = norm(input);
    if base.is_empty() {
        return vec![];
    }
    let hans = mapped(&base, 2);
    let hant = mapped(&base, 3);
    let lang = locale.map(|value| value.split('-').next().unwrap().to_ascii_lowercase());
    let japanese = base.chars().any(|c| {
        ('ぁ'..='ヿ').contains(&c) || "撃譲囲圧亜壱仮価効剣剤勧単営団塩変奥専届弁応挙捜斉斎暁桜検権歓残沢済渋満滝点献獣発県砕税穂粋粛総縁縄聴脳蔵薬覚覧訳証誉読豊賛転辺郷酔釈鉄銭録関険隠雑霊顕験髪鶏麺".contains(c)
    }) || mapped(&mapped(&base, 1), 2) != hans;
    let mut out = vec![];
    let mut push = |key: String| {
        if !key.is_empty() && !out.contains(&key) {
            out.push(key);
        }
    };
    push(base.clone());
    push(hans.clone());
    push(hant);
    if lang.as_deref() == Some("ja") || (lang.is_none() && japanese) {
        if let Some(roman) = hepburn(&base) {
            push(roman);
        }
    } else if (lang.as_deref() == Some("zh") || lang.is_none())
        && !base.chars().any(|c| ('ぁ'..='ヿ').contains(&c))
        && base.chars().any(|c| ('一'..='鿿').contains(&c))
    {
        push(mapped(&hans, 4).replace(' ', ""));
    }
    out
}
