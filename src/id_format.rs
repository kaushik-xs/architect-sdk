//! Formatted ID columns (`ColumnConfig.id_format`): a pattern such as `INV-{YYYY}-{seq:5}` that
//! the server renders on insert from an auto-incrementing counter.
//!
//! Counters live in the companion table `{table}_id_counters` (created by migrations next to the
//! source table, so the counter bump shares the insert's transaction and a rolled-back insert
//! gives its number back). A counter is keyed by (tenant, column, counter key), where the counter
//! key is the pattern rendered with every token except `{seq}`. A date or `{col:…}` token in the
//! pattern therefore starts a fresh counter whenever its value changes: `INV-{YYYY}-{seq:5}`
//! restarts at 1 each year, `{col:branch}/{seq}` counts per branch.
//!
//! Tokens: `{seq}` / `{seq:N}` (the counter, zero-padded to N digits, exactly one per pattern),
//! `{YYYY}` `{YY}` `{MM}` `{DD}` (insert date in the configured UTC offset), `{col:name}` (value
//! of another column of the same row). `{{` and `}}` are literal braces.

use chrono::{DateTime, Datelike, FixedOffset, Utc};
use serde_json::Value;
use std::collections::HashMap;

/// Largest `{seq:N}` padding width.
const MAX_SEQ_WIDTH: usize = 20;

/// Longest counter key the `{table}_id_counters` table can store (`VARCHAR(255)`).
const MAX_COUNTER_KEY_LEN: usize = 255;

/// Name of the companion table holding a table's formatted-ID counters.
pub fn id_counter_table_name(table: &str) -> String {
    format!("{}_id_counters", table)
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Literal(String),
    Seq { width: usize },
    Year4,
    Year2,
    Month,
    Day,
    Column(String),
}

/// A parsed `id_format` pattern.
#[derive(Clone, Debug)]
pub struct IdPattern {
    tokens: Vec<Token>,
    offset: FixedOffset,
}

/// A pattern rendered for one row, waiting for its sequence number.
#[derive(Debug)]
pub struct PendingId {
    prefix: String,
    suffix: String,
    width: usize,
}

impl PendingId {
    /// Identifies the counter this row draws from: the rendered pattern with `{seq}` left in.
    pub fn counter_key(&self) -> String {
        format!("{}{{seq}}{}", self.prefix, self.suffix)
    }

    /// The final ID for sequence number `seq`. Numbers wider than the padding are never truncated.
    pub fn finish(&self, seq: i64) -> String {
        format!(
            "{}{:0width$}{}",
            self.prefix,
            seq,
            self.suffix,
            width = self.width
        )
    }
}

impl IdPattern {
    /// Parse `pattern`; `utc_offset` (`+05:30`, `-08:00`, `Z`, `UTC`) sets the zone for date tokens.
    pub fn parse(pattern: &str, utc_offset: Option<&str>) -> Result<Self, String> {
        let offset = match utc_offset {
            Some(s) => parse_utc_offset(s)?,
            None => FixedOffset::east_opt(0).expect("zero offset"),
        };
        let mut tokens: Vec<Token> = Vec::new();
        let mut literal = String::new();
        let mut chars = pattern.chars().peekable();
        while let Some(ch) = chars.next() {
            match ch {
                '{' if chars.peek() == Some(&'{') => {
                    chars.next();
                    literal.push('{');
                }
                '}' if chars.peek() == Some(&'}') => {
                    chars.next();
                    literal.push('}');
                }
                '}' => return Err("unmatched '}' (write '}}' for a literal brace)".into()),
                '{' => {
                    let mut name = String::new();
                    loop {
                        match chars.next() {
                            Some('}') => break,
                            Some('{') | None => {
                                return Err("unclosed '{' (write '{{' for a literal brace)".into())
                            }
                            Some(c) => name.push(c),
                        }
                    }
                    if !literal.is_empty() {
                        tokens.push(Token::Literal(std::mem::take(&mut literal)));
                    }
                    tokens.push(parse_token(&name)?);
                }
                c => literal.push(c),
            }
        }
        if !literal.is_empty() {
            tokens.push(Token::Literal(literal));
        }

        let seq_positions: Vec<usize> = tokens
            .iter()
            .enumerate()
            .filter(|(_, t)| matches!(t, Token::Seq { .. }))
            .map(|(i, _)| i)
            .collect();
        let [seq_at] = seq_positions[..] else {
            return Err("must contain exactly one {seq} token".into());
        };
        // `{col:a}{seq}` is ambiguous: a="1", seq=23 and a="12", seq=3 both render "123".
        let is_column = |i: Option<usize>| {
            i.and_then(|i| tokens.get(i))
                .is_some_and(|t| matches!(t, Token::Column(_)))
        };
        if is_column(seq_at.checked_sub(1)) || is_column(Some(seq_at + 1)) {
            return Err("{seq} must be separated from a {col:…} token by literal text".into());
        }
        Ok(IdPattern { tokens, offset })
    }

    /// Names of the columns referenced by `{col:…}` tokens.
    pub fn column_refs(&self) -> impl Iterator<Item = &str> {
        self.tokens.iter().filter_map(|t| match t {
            Token::Column(c) => Some(c.as_str()),
            _ => None,
        })
    }

    /// Render every token except `{seq}` for a row being inserted at `now`. Fails when a
    /// referenced column is missing, null, or not a scalar in `row`.
    pub fn render(
        &self,
        now: DateTime<Utc>,
        row: &HashMap<String, Value>,
    ) -> Result<PendingId, String> {
        let local = now.with_timezone(&self.offset);
        let mut prefix = String::new();
        let mut suffix = String::new();
        let mut width = 0;
        let mut seen_seq = false;
        for token in &self.tokens {
            let out = if seen_seq { &mut suffix } else { &mut prefix };
            match token {
                Token::Literal(s) => out.push_str(s),
                Token::Seq { width: w } => {
                    width = *w;
                    seen_seq = true;
                }
                Token::Year4 => out.push_str(&format!("{:04}", local.year())),
                Token::Year2 => out.push_str(&format!("{:02}", local.year().rem_euclid(100))),
                Token::Month => out.push_str(&format!("{:02}", local.month())),
                Token::Day => out.push_str(&format!("{:02}", local.day())),
                Token::Column(name) => match row.get(name) {
                    Some(Value::String(s)) => out.push_str(s),
                    Some(Value::Number(n)) => out.push_str(&n.to_string()),
                    Some(Value::Bool(b)) => out.push_str(&b.to_string()),
                    Some(Value::Null) | None => {
                        return Err(format!("{} is required to generate the id", name))
                    }
                    Some(_) => return Err(format!("{} must be a string or number", name)),
                },
            }
        }
        let pending = PendingId {
            prefix,
            suffix,
            width,
        };
        if pending.counter_key().chars().count() > MAX_COUNTER_KEY_LEN {
            return Err(format!(
                "generated id prefix exceeds {} characters",
                MAX_COUNTER_KEY_LEN
            ));
        }
        Ok(pending)
    }
}

fn parse_token(name: &str) -> Result<Token, String> {
    match name {
        "seq" => Ok(Token::Seq { width: 0 }),
        "YYYY" => Ok(Token::Year4),
        "YY" => Ok(Token::Year2),
        "MM" => Ok(Token::Month),
        "DD" => Ok(Token::Day),
        _ => {
            if let Some(w) = name.strip_prefix("seq:") {
                let width: usize = w
                    .parse()
                    .map_err(|_| format!("invalid {{seq}} width '{}'", w))?;
                if !(1..=MAX_SEQ_WIDTH).contains(&width) {
                    return Err(format!("{{seq}} width must be 1..={}", MAX_SEQ_WIDTH));
                }
                Ok(Token::Seq { width })
            } else if let Some(col) = name.strip_prefix("col:") {
                if col.is_empty() {
                    return Err("{col:…} needs a column name".into());
                }
                Ok(Token::Column(col.to_string()))
            } else {
                Err(format!(
                    "unknown token '{{{}}}' (expected seq, seq:N, YYYY, YY, MM, DD or col:name)",
                    name
                ))
            }
        }
    }
}

/// `+05:30`, `-0800`, `+05`, `Z` or `UTC` → a fixed offset east of UTC.
fn parse_utc_offset(s: &str) -> Result<FixedOffset, String> {
    let invalid = || format!("invalid utc_offset '{}' (expected e.g. +05:30)", s);
    let s = s.trim();
    if s.eq_ignore_ascii_case("z") || s.eq_ignore_ascii_case("utc") {
        return Ok(FixedOffset::east_opt(0).expect("zero offset"));
    }
    let (sign, rest) = if let Some(rest) = s.strip_prefix('+') {
        (1, rest)
    } else if let Some(rest) = s.strip_prefix('-') {
        (-1, rest)
    } else {
        return Err(invalid());
    };
    let digits: String = rest.chars().filter(|c| *c != ':').collect();
    if !digits.chars().all(|c| c.is_ascii_digit()) {
        return Err(invalid());
    }
    let (h, m) = match digits.len() {
        2 => (&digits[..2], "0"),
        4 => (&digits[..2], &digits[2..]),
        _ => return Err(invalid()),
    };
    let h: i32 = h.parse().map_err(|_| invalid())?;
    let m: i32 = m.parse().map_err(|_| invalid())?;
    if h > 14 || m > 59 {
        return Err(invalid());
    }
    FixedOffset::east_opt(sign * (h * 3600 + m * 60)).ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn at(y: i32, mo: u32, d: u32, h: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, 0, 0).unwrap()
    }

    fn row(pairs: &[(&str, Value)]) -> HashMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn renders_dates_and_padding() {
        let p = IdPattern::parse("INV-{YYYY}-{seq:5}", None).unwrap();
        let pending = p.render(at(2026, 11, 30, 10), &row(&[])).unwrap();
        assert_eq!(pending.counter_key(), "INV-2026-{seq}");
        assert_eq!(pending.finish(42), "INV-2026-00042");
        assert_eq!(pending.finish(1234567), "INV-2026-1234567");
    }

    #[test]
    fn short_date_tokens_and_column_values() {
        let p = IdPattern::parse("{col:branch}/{YY}{MM}{DD}/{seq}", None).unwrap();
        let pending = p
            .render(at(2026, 3, 7, 0), &row(&[("branch", json!("BLR"))]))
            .unwrap();
        assert_eq!(pending.counter_key(), "BLR/260307/{seq}");
        assert_eq!(pending.finish(9), "BLR/260307/9");
        assert_eq!(p.column_refs().collect::<Vec<_>>(), vec!["branch"]);
    }

    #[test]
    fn utc_offset_shifts_the_date() {
        let p = IdPattern::parse("{YYYY}-{seq}", Some("+05:30")).unwrap();
        // 20:00 UTC on Dec 31 is already Jan 1 in IST.
        let pending = p.render(at(2025, 12, 31, 20), &row(&[])).unwrap();
        assert_eq!(pending.counter_key(), "2026-{seq}");
        let p = IdPattern::parse("{YYYY}-{seq}", Some("-0800")).unwrap();
        let pending = p.render(at(2026, 1, 1, 4), &row(&[])).unwrap();
        assert_eq!(pending.counter_key(), "2025-{seq}");
    }

    #[test]
    fn literal_braces() {
        let p = IdPattern::parse("{{X}}-{seq}", None).unwrap();
        let pending = p.render(at(2026, 1, 1, 0), &row(&[])).unwrap();
        assert_eq!(pending.finish(1), "{X}-1");
    }

    #[test]
    fn missing_column_value_fails() {
        let p = IdPattern::parse("{col:branch}-{seq}", None).unwrap();
        assert!(p.render(at(2026, 1, 1, 0), &row(&[])).is_err());
        assert!(p
            .render(at(2026, 1, 1, 0), &row(&[("branch", Value::Null)]))
            .is_err());
    }

    #[test]
    fn invalid_patterns_fail() {
        for bad in [
            "INV-",
            "{seq}-{seq}",
            "{seq:0}",
            "{seq:21}",
            "{seq:x}",
            "{nope}-{seq}",
            "{seq",
            "seq}",
            "{col:}-{seq}",
            "{col:a}{seq}",
            "{seq}{col:a}",
        ] {
            assert!(IdPattern::parse(bad, None).is_err(), "{bad} should fail");
        }
        assert!(IdPattern::parse("{seq}", Some("IST")).is_err());
        assert!(IdPattern::parse("{seq}", Some("+15:00")).is_err());
    }
}
