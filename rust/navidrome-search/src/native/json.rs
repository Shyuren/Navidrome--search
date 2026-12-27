use std::{collections::BTreeMap, fmt::Write};
pub type Object = BTreeMap<String, Value>;
#[derive(Clone, PartialEq, Eq)]
pub enum Value {
    Text(String),
    Number(String),
    Bool(bool),
    Null,
    Array(Vec<Value>),
    Object(Object),
}
impl Value {
    pub fn text(&self) -> Option<&str> {
        if let Self::Text(raw) = self {
            Some(raw)
        } else {
            None
        }
    }
    pub fn scalar(&self) -> Option<&str> {
        if let Self::Number(raw) = self {
            Some(raw)
        } else {
            self.text()
        }
    }
    pub fn object(&self) -> Option<&Object> {
        if let Self::Object(fields) = self {
            Some(fields)
        } else {
            None
        }
    }
    pub fn parse(raw: &str) -> Option<Self> {
        let mut parser = Parser {
            rest: raw,
            nodes: 0,
        };
        let value = parser.value(0)?;
        parser.space();
        parser.rest.is_empty().then_some(value)
    }
    pub fn encode(&self, out: &mut String) {
        match self {
            Self::Text(raw) => quote(raw, out),
            Self::Number(raw) => out.push_str(raw),
            Self::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
            Self::Null => out.push_str("null"),
            Self::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push_str(", ")
                    }
                    item.encode(out)
                }
                out.push(']')
            }
            Self::Object(fields) => encode_object(fields, out),
        }
    }
}
pub fn encode_object(fields: &Object, out: &mut String) {
    out.push('{');
    for (index, (key, item)) in fields.iter().enumerate() {
        if index > 0 {
            out.push_str(", ")
        }
        quote(key, out);
        out.push_str(": ");
        item.encode(out)
    }
    out.push('}')
}
fn quote(raw: &str, out: &mut String) {
    out.push('"');
    for ch in raw.chars() {
        match ch {
            '"' | '\\' => {
                out.push('\\');
                out.push(ch)
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\0'..='\x1f' => write!(out, "\\u{:04x}", ch as u32).unwrap(),
            other => out.push(other),
        }
    }
    out.push('"')
}
struct Parser<'a> {
    rest: &'a str,
    nodes: usize,
}
impl Parser<'_> {
    fn space(&mut self) {
        self.rest = self.rest.trim_start_matches([' ', '\r', '\n', '\t'])
    }
    fn take(&mut self, token: &str) -> bool {
        if let Some(rest) = self.rest.strip_prefix(token) {
            self.rest = rest;
            true
        } else {
            false
        }
    }
    fn hex(&mut self) -> Option<u16> {
        let (part, rest) = self.rest.split_at_checked(4)?;
        self.rest = rest;
        part.bytes()
            .all(|byte| byte.is_ascii_hexdigit())
            .then_some(())?;
        u16::from_str_radix(part, 16).ok()
    }
    fn string(&mut self) -> Option<String> {
        self.take("\"").then_some(())?;
        let mut result = String::new();
        loop {
            let mut chars = self.rest.chars();
            let ch = chars.next()?;
            self.rest = chars.as_str();
            match ch {
                '"' => return Some(result),
                '\\' => {
                    let escape = chars.next()?;
                    self.rest = chars.as_str();
                    result.push(match escape {
                        '"' | '/' | '\\' => escape,
                        'b' => '\x08',
                        'f' => '\x0c',
                        'r' => '\r',
                        'n' => '\n',
                        't' => '\t',
                        'u' => {
                            let unit = self.hex()?;
                            if (0xd800..=0xdbff).contains(&unit) {
                                self.take("\\u").then_some(())?;
                                char::decode_utf16([unit, self.hex()?]).next()?.ok()?
                            } else {
                                char::from_u32(unit.into())?
                            }
                        }
                        _ => return None,
                    })
                }
                '\0'..='\x1f' => return None,
                other => result.push(other),
            }
        }
    }
    fn digits(&mut self) -> Option<()> {
        let old = self.rest.len();
        self.rest = self.rest.trim_start_matches(|ch: char| ch.is_ascii_digit());
        (self.rest.len() < old).then_some(())
    }
    fn number(&mut self) -> Option<Value> {
        let raw = self.rest;
        self.take("-");
        if !self.take("0") {
            self.digits()?
        }
        if self.take(".") {
            self.digits()?
        }
        if self.take("e") || self.take("E") {
            if !self.take("-") {
                self.take("+");
            }
            self.digits()?
        }
        let number = &raw[..raw.len() - self.rest.len()];
        number
            .parse::<f64>()
            .ok()?
            .is_finite()
            .then(|| Value::Number(number.into()))
    }
    fn value(&mut self, depth: usize) -> Option<Value> {
        self.nodes += 1;
        if depth > 64 || self.nodes > 131072 {
            return None;
        }
        self.space();
        if self.take("{") {
            let mut fields = Object::new();
            self.space();
            if !self.take("}") {
                loop {
                    self.space();
                    let key = self.string()?;
                    self.space();
                    self.take(":").then_some(())?;
                    if fields.insert(key, self.value(depth + 1)?).is_some() {
                        return None;
                    }
                    self.space();
                    if self.take("}") {
                        break;
                    }
                    self.take(",").then_some(())?;
                }
            }
            Some(Value::Object(fields))
        } else if self.take("[") {
            let mut items = Vec::new();
            self.space();
            if !self.take("]") {
                loop {
                    items.push(self.value(depth + 1)?);
                    self.space();
                    if self.take("]") {
                        break;
                    }
                    self.take(",").then_some(())?;
                }
            }
            Some(Value::Array(items))
        } else if self.rest.starts_with('"') {
            self.string().map(Value::Text)
        } else if self.take("true") {
            Some(Value::Bool(true))
        } else if self.take("false") {
            Some(Value::Bool(false))
        } else if self.take("null") {
            Some(Value::Null)
        } else {
            self.number()
        }
    }
}
