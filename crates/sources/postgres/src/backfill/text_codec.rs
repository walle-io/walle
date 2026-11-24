//! Postgres text-format cell parser, vendored from supabase/etl.
//!
//! The backfill chunk reader fetches rows with the simple-query protocol (text format), the same
//! representation the replication stream carries, and decodes each value with the same function
//! etl's apply worker uses, so a backfilled row decodes exactly like a streamed one.
//!
//! Copyright (c) Supabase. Licensed under the Apache License, Version 2.0
//! (<http://www.apache.org/licenses/LICENSE-2.0>), as is the upstream project.
//!
//! Origin: <https://github.com/supabase/etl>, pinned rev
//! `bb1eec6342d4a7437c74d5fe26c0f994b7ab6a0d`, files
//! - `crates/etl/src/postgres/codec/text.rs`
//! - `crates/etl/src/postgres/codec/time.rs`
//! - `crates/etl/src/postgres/codec/bool.rs`
//! - `crates/etl/src/postgres/codec/hex.rs`
//!
//! Modifications from upstream:
//! - The four files are merged into this one module, with one `mod` per original file for the
//!   tests; function bodies are unchanged.
//! - `parse_cell_from_postgres_text` is exposed as [`parse_cell`] (`pub(crate)`); the crate
//!   internal paths (`crate::data`, `crate::error`, `crate::bail`, ...) became etl's public ones
//!   (`etl::data`, `etl::error`, `etl::bail`, `etl::etl_error`), and `Type` comes from
//!   `etl::schema`.
//! - `unknown_types_to_string` builds its unsupported type from a built-in one (`money`) instead
//!   of a hand-made `tokio_postgres` type.
//! - The file is formatted with this repository's rustfmt settings, and carries a module-level
//!   `allow` for one clippy lint (`chunks_exact_to_as_chunks`) that the vendored code trips under
//!   this repository's toolchain; no code was changed for it.
//! - The `kani` verification modules, the `check_fast_paths_match_chrono` fuzz helper and the
//!   property tests behind etl's `test-utils` feature are not vendored; all other unit tests of
//!   these functions are kept.

#![allow(clippy::chunks_exact_to_as_chunks)]

use core::str;
use std::borrow::Cow;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use etl::{
    bail,
    data::{ArrayCell, Cell},
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::Type,
};
use etl_postgres::{
    time::{
        DATE_FORMAT, Date, ParseTimeError, PgTime, PgTimeTz, TIME_FORMAT, TIMESTAMP_FORMAT,
        Timestamp, parse_postgres_utc_offset,
    },
    type_utils::is_array_type,
};
use uuid::Uuid;

// ---- bool.rs ----

/// Parses a Postgres boolean value from its text format representation.
///
/// Postgres represents boolean values in text format as single characters:
/// - `"t"` → `true` (exactly one lowercase 't')
/// - `"f"` → `false` (exactly one lowercase 'f')
fn parse_bool(s: &str) -> EtlResult<bool> {
    if s == "t" {
        Ok(true)
    } else if s == "f" {
        Ok(false)
    } else {
        bail!(
            ErrorKind::InvalidData,
            "Invalid boolean value",
            "Boolean value must be 't' or 'f'"
        );
    }
}

// ---- hex.rs ----

/// Converts a Postgres bytea hex string to a byte array.
///
/// This function parses Postgres's hex-encoded bytea format, which uses the
/// `\x` prefix followed by hexadecimal digits. Each pair of hex digits
/// represents one byte in the output array.
fn parse_bytea_hex_string(value: &str) -> EtlResult<Vec<u8>> {
    let Some(value) = value.as_bytes().strip_prefix(b"\\x") else {
        bail!(
            ErrorKind::ConversionError,
            "Bytea hex string conversion failed",
            "Missing '\\x' prefix"
        );
    };

    let mut result = Vec::with_capacity(value.len() / 2);
    if !value.len().is_multiple_of(2) {
        bail!(
            ErrorKind::ConversionError,
            "Bytea hex string conversion failed",
            "Odd number of hexadecimal digits"
        );
    }

    for digits in value.chunks_exact(2) {
        let high = parse_hex_digit(digits[0])?;
        let low = parse_hex_digit(digits[1])?;
        result.push((high << 4) | low);
    }

    Ok(result)
}

/// Parses one ASCII hexadecimal digit.
fn parse_hex_digit(byte: u8) -> EtlResult<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => {
            bail!(
                ErrorKind::ConversionError,
                "Bytea hex string conversion failed",
                "Invalid hexadecimal digit"
            );
        }
    }
}

// ---- time.rs ----

/// Minimum byte index after `YYYY-MM-DD` where a UTC offset sign can appear.
const MIN_TIMESTAMP_OFFSET_INDEX: usize = 10;

/// Returns whether `value` already uses chrono's year syntax: a four-byte
/// year other than `0000`, ended by the first `-`, with no `BC` suffix.
///
/// Almost every value has this form, so it is checked on bytes before the
/// era and year are split out.
fn has_plain_year(value: &str) -> bool {
    let bytes = value.as_bytes();

    matches!(
        bytes.split_first_chunk::<4>(),
        Some((year, [b'-', ..])) if !year.contains(&b'-') && year != b"0000"
    ) && !bytes.ends_with(b" BC")
}

/// Converts Postgres era notation to chrono's astronomical year syntax.
///
/// Finite values remain limited to chrono's calendar range.
fn normalize_year(value: &str) -> Result<Cow<'_, str>, ParseTimeError> {
    if has_plain_year(value) {
        return Ok(Cow::Borrowed(value));
    }

    let (value, bc) = value
        .strip_suffix(" BC")
        .map_or((value, false), |value| (value, true));
    let (year, rest) = value.split_once('-').ok_or(ParseTimeError::InvalidSyntax)?;
    if year.is_empty() || !year.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ParseTimeError::InvalidSyntax);
    }
    let year: i32 = year.parse().map_err(|_| ParseTimeError::InvalidSyntax)?;
    if year == 0 {
        return Err(ParseTimeError::InvalidSyntax);
    }
    let year = if bc { 1 - year } else { year };
    let year = if (0..10_000).contains(&year) {
        format!("{year:04}")
    } else {
        format!("{year:+05}")
    };
    Ok(Cow::Owned(format!("{year}-{rest}")))
}

/// Parses a finite or infinite Postgres date.
fn parse_postgres_date(value: &str) -> Result<Date<NaiveDate>, ParseTimeError> {
    match value {
        "infinity" => Ok(Date::PosInfinity),
        "-infinity" => Ok(Date::NegInfinity),
        _ => Ok(Date::Value(parse_finite_date(&normalize_year(value)?)?)),
    }
}

/// Parses a Postgres time, preserving the distinct end-of-day value.
fn parse_postgres_time(value: &str) -> Result<PgTime, ParseTimeError> {
    if value.starts_with("24:") {
        return value.parse();
    }
    Ok(PgTime::Value(parse_finite_time(value)?))
}

/// Parses a finite or infinite Postgres timestamp.
fn parse_postgres_timestamp(value: &str) -> Result<Timestamp<NaiveDateTime>, ParseTimeError> {
    match value {
        "infinity" => Ok(Timestamp::PosInfinity),
        "-infinity" => Ok(Timestamp::NegInfinity),
        _ => Ok(Timestamp::Value(parse_finite_timestamp(&normalize_year(
            value,
        )?)?)),
    }
}

/// Parses a Postgres timestamp with time zone and normalizes finite values to
/// UTC.
fn parse_postgres_timestamptz(
    value: &str,
) -> Result<Timestamp<chrono::DateTime<chrono::Utc>>, ParseTimeError> {
    match value {
        "infinity" => Ok(Timestamp::PosInfinity),
        "-infinity" => Ok(Timestamp::NegInfinity),
        _ => Ok(Timestamp::Value(
            parse_finite_timestamptz(&normalize_year(value)?)?.into(),
        )),
    }
}

/// Parses a Postgres `time with time zone` text value.
///
/// Postgres emits `HH:MM:SS[.ffffff]` followed by a numeric UTC offset on
/// replication connections. That shape is decoded with the fixed-layout time
/// parser; anything else falls back to [`PgTimeTz`]'s parser so accepted and
/// rejected inputs stay identical.
fn parse_postgres_timetz(value: &str) -> Result<PgTimeTz, ParseTimeError> {
    if let Some(timetz) = parse_iso_timetz_fast(value) {
        return Ok(timetz);
    }

    value.parse()
}

/// Parses a Postgres `date` text value.
///
/// Postgres emits ISO dates as `YYYY-MM-DD` on replication connections. That
/// shape is decoded with a fixed-layout byte parser; anything else falls back
/// to chrono's format machinery so accepted and rejected inputs stay identical.
fn parse_finite_date(value: &str) -> Result<NaiveDate, chrono::ParseError> {
    if let Some(date) = parse_iso_date_fast(value.as_bytes()) {
        return Ok(date);
    }

    NaiveDate::parse_from_str(value, DATE_FORMAT)
}

/// Parses a Postgres `time` text value.
///
/// Postgres emits ISO times as `HH:MM:SS[.ffffff]` on replication connections.
/// That shape is decoded with a fixed-layout byte parser; anything else falls
/// back to chrono's format machinery so accepted and rejected inputs stay
/// identical.
fn parse_finite_time(value: &str) -> Result<NaiveTime, chrono::ParseError> {
    if let Some(time) = parse_iso_time_fast(value.as_bytes()) {
        return Ok(time);
    }

    NaiveTime::parse_from_str(value, TIME_FORMAT)
}

/// Parses a Postgres `timestamp` text value.
///
/// Postgres emits ISO timestamps as `YYYY-MM-DD HH:MM:SS[.ffffff]` on
/// replication connections. That shape is decoded with a fixed-layout byte
/// parser; anything else falls back to chrono's format machinery so accepted
/// and rejected inputs stay identical.
fn parse_finite_timestamp(value: &str) -> Result<NaiveDateTime, chrono::ParseError> {
    if let Some(timestamp) = parse_iso_timestamp_fast(value.as_bytes()) {
        return Ok(timestamp);
    }

    NaiveDateTime::parse_from_str(value, TIMESTAMP_FORMAT)
}

/// Parses a Postgres `timestamp with time zone` text value.
///
/// Replication connections set the Postgres session timezone to UTC. This
/// parser accepts numeric offsets, but UTC session output keeps `timestamptz`
/// values deterministic before they are normalized into [`chrono::Utc`].
fn parse_finite_timestamptz(value: &str) -> Result<DateTime<FixedOffset>, ParseTimeError> {
    let (timestamp, offset) = split_timestamp_offset(value).ok_or(ParseTimeError::InvalidSyntax)?;
    let timestamp = parse_finite_timestamp(timestamp.trim_end())?;
    let offset = parse_postgres_utc_offset(offset).ok_or(ParseTimeError::InvalidSyntax)?;

    offset
        .from_local_datetime(&timestamp)
        .single()
        .ok_or(ParseTimeError::InvalidSyntax)
}

/// Parses two ASCII decimal digits into a number.
#[inline]
fn parse_two_digits([high, low]: [u8; 2]) -> Option<u32> {
    let high = high.wrapping_sub(b'0');
    let low = low.wrapping_sub(b'0');
    if high > 9 || low > 9 {
        return None;
    }

    Some(u32::from(high) * 10 + u32::from(low))
}

/// Parses a strict `YYYY-MM-DD` byte layout into a [`NaiveDate`].
///
/// Returns [`None`] for any deviation, including out-of-range components, so
/// the caller can defer to chrono for the exact accept/reject decision.
fn parse_iso_date_fast(bytes: &[u8]) -> Option<NaiveDate> {
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }

    let year =
        parse_two_digits([bytes[0], bytes[1]])? * 100 + parse_two_digits([bytes[2], bytes[3]])?;
    let month = parse_two_digits([bytes[5], bytes[6]])?;
    let day = parse_two_digits([bytes[8], bytes[9]])?;

    NaiveDate::from_ymd_opt(year as i32, month, day)
}

/// Parses a strict `HH:MM:SS[.f{1,9}]` byte layout into a [`NaiveTime`].
///
/// Returns [`None`] for any deviation, including out-of-range components and
/// leap seconds, so the caller can defer to chrono for the exact accept/reject
/// decision.
fn parse_iso_time_fast(bytes: &[u8]) -> Option<NaiveTime> {
    if bytes.len() < 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }

    let hour = parse_two_digits([bytes[0], bytes[1]])?;
    let minute = parse_two_digits([bytes[3], bytes[4]])?;
    let second = parse_two_digits([bytes[6], bytes[7]])?;

    let nanos = if bytes.len() == 8 {
        0
    } else {
        if bytes[8] != b'.' {
            return None;
        }

        let fraction = &bytes[9..];
        if fraction.is_empty() || fraction.len() > 9 {
            return None;
        }

        let mut nanos: u32 = 0;
        for &byte in fraction {
            let digit = byte.wrapping_sub(b'0');
            if digit > 9 {
                return None;
            }
            nanos = nanos * 10 + u32::from(digit);
        }

        nanos * 10u32.pow(9 - fraction.len() as u32)
    };

    NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)
}

/// Parses a strict `YYYY-MM-DD HH:MM:SS[.f{1,9}]` byte layout into a
/// [`NaiveDateTime`].
fn parse_iso_timestamp_fast(bytes: &[u8]) -> Option<NaiveDateTime> {
    if bytes.len() < 19 || bytes[10] != b' ' {
        return None;
    }

    let date = parse_iso_date_fast(&bytes[..10])?;
    let time = parse_iso_time_fast(&bytes[11..])?;

    Some(NaiveDateTime::new(date, time))
}

/// Parses a strict `HH:MM:SS[.f{1,9}]` layout followed by a numeric UTC offset
/// into a [`PgTimeTz`].
///
/// Returns [`None`] for any deviation, including the end-of-day time
/// `24:00:00`, so the caller can defer to [`PgTimeTz`]'s parser for the exact
/// accept/reject decision.
fn parse_iso_timetz_fast(value: &str) -> Option<PgTimeTz> {
    // The offset starts at the last sign. A sign is ASCII, so the split falls
    // on a character boundary.
    let sign_index = value
        .bytes()
        .rposition(|byte| matches!(byte, b'+' | b'-'))?;
    let (time, offset) = value.split_at(sign_index);

    let time = parse_iso_time_fast(time.as_bytes())?;
    let offset = parse_postgres_utc_offset(offset)?;

    Some(PgTimeTz::new(time, offset))
}

/// Splits a timestamp string into timestamp and numeric UTC offset parts.
///
/// The offset starts at the last sign, which must come after the date. A sign
/// is ASCII, so scanning bytes finds the same position as scanning characters
/// and the split falls on a character boundary.
fn split_timestamp_offset(value: &str) -> Option<(&str, &str)> {
    let sign_index = value
        .bytes()
        .rposition(|byte| matches!(byte, b'+' | b'-'))?;

    (sign_index > MIN_TIMESTAMP_OFFSET_INDEX).then(|| value.split_at(sign_index))
}

// ---- text.rs ----

/// Deepest container nesting [`serde_json`] decodes.
///
/// serde_json stops with a recursion error at 128 nested arrays or objects.
/// Postgres accepts deeper `json` and `jsonb` values.
const MAX_JSON_NESTING_DEPTH: usize = 127;

/// Returns whether JSON `bytes` nest arrays and objects more than `limit`
/// levels deep.
///
/// Brackets inside strings do not count. Every structural JSON byte is ASCII
/// and UTF-8 continuation bytes never are, so scanning bytes is exact.
fn json_nesting_exceeds(bytes: &[u8], limit: usize) -> bool {
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for &byte in bytes {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }

        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > limit {
                    return true;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }

    false
}

/// Parses Postgres `json` or `jsonb` output text.
///
/// # Errors
///
/// Returns [`ErrorKind::UnsupportedSourceValue`] when the value nests deeper
/// than [`MAX_JSON_NESTING_DEPTH`]. Postgres accepts such values, so the row
/// fails the same way on every retry until the value changes.
fn parse_json(str: &str) -> EtlResult<serde_json::Value> {
    serde_json::from_str(str).map_err(|error| {
        // Classify only failed parses, so valid values are scanned once.
        if json_nesting_exceeds(str.as_bytes(), MAX_JSON_NESTING_DEPTH) {
            etl_error!(
                ErrorKind::UnsupportedSourceValue,
                "JSON value is nested too deeply",
                format!("ETL decodes JSON nested at most {MAX_JSON_NESTING_DEPTH} levels deep")
            )
            .with_source(error)
        } else {
            error.into()
        }
    })
}

/// Converts a Postgres text-format string to a typed [`Cell`] value.
///
/// This method parses Postgres's text representation of various data types into
/// strongly-typed [`Cell`] variants. It handles all major Postgres types
/// including arrays, and provides comprehensive error handling for malformed
/// input.
///
/// For array types, it delegates to [`parse_cell_from_postgres_text_array`]
/// which handles Postgres's array literal syntax with proper escaping and null
/// value support.
fn parse_cell_from_postgres_text(typ: &Type, str: &str) -> EtlResult<Cell> {
    match *typ {
        Type::BOOL => Ok(Cell::Bool(parse_bool(str)?)),
        Type::BOOL_ARRAY => parse_cell_from_postgres_text_array(str, parse_bool, ArrayCell::Bool),
        Type::INT2 => Ok(Cell::I16(str.parse()?)),
        Type::INT2_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::I16)
        }
        Type::INT4 => Ok(Cell::I32(str.parse()?)),
        Type::INT4_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::I32)
        }
        Type::INT8 => Ok(Cell::I64(str.parse()?)),
        Type::INT8_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::I64)
        }
        Type::FLOAT4 => Ok(Cell::F32(str.parse()?)),
        Type::FLOAT4_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::F32)
        }
        Type::FLOAT8 => Ok(Cell::F64(str.parse()?)),
        Type::FLOAT8_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::F64)
        }
        Type::NUMERIC => Ok(Cell::Numeric(str.parse()?)),
        Type::NUMERIC_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::Numeric)
        }
        Type::BYTEA => Ok(Cell::Bytes(parse_bytea_hex_string(str)?)),
        Type::BYTEA_ARRAY => {
            parse_cell_from_postgres_text_array(str, parse_bytea_hex_string, ArrayCell::Bytes)
        }
        Type::DATE => {
            let val = parse_postgres_date(str)?;
            Ok(Cell::Date(val))
        }
        Type::DATE_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_date(str)?),
            ArrayCell::Date,
        ),
        Type::TIME => {
            let val = parse_postgres_time(str)?;
            Ok(Cell::Time(val))
        }
        Type::TIME_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_time(str)?),
            ArrayCell::Time,
        ),
        Type::TIMETZ => {
            let val = parse_postgres_timetz(str)?;
            Ok(Cell::TimeTz(val))
        }
        Type::TIMETZ_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_timetz(str)?),
            ArrayCell::TimeTz,
        ),
        Type::TIMESTAMP => {
            let val = parse_postgres_timestamp(str)?;
            Ok(Cell::Timestamp(val))
        }
        Type::TIMESTAMP_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_timestamp(str)?),
            ArrayCell::Timestamp,
        ),
        Type::TIMESTAMPTZ => {
            let val = parse_postgres_timestamptz(str)?;
            Ok(Cell::TimestampTz(val))
        }
        Type::TIMESTAMPTZ_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_timestamptz(str)?),
            ArrayCell::TimestampTz,
        ),
        Type::UUID => {
            let val = Uuid::parse_str(str)?;
            Ok(Cell::Uuid(val))
        }
        Type::UUID_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(Uuid::parse_str(str)?),
            ArrayCell::Uuid,
        ),
        Type::JSON | Type::JSONB => Ok(Cell::Json(parse_json(str)?)),
        Type::JSON_ARRAY | Type::JSONB_ARRAY => {
            parse_cell_from_postgres_text_array(str, parse_json, ArrayCell::Json)
        }
        Type::OID => {
            let val: u32 = str.parse()?;
            Ok(Cell::U32(val))
        }
        Type::OID_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::U32)
        }
        // `box` is the only built-in type whose array elements are separated by
        // `;` instead of `,`, because its text output itself contains commas.
        Type::BOX_ARRAY => parse_cell_from_postgres_text_array_with_delimiter(
            str,
            b';',
            |str| Ok(str.to_owned()),
            ArrayCell::String,
        ),
        // [`Cell`] is only the internal Rust value representation. The source Postgres type is
        // still available from the corresponding [`ColumnSchema`], so values that do not need a
        // specialized Rust type preserve their Postgres text output here.
        _ if is_array_type(typ) => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.to_owned()), ArrayCell::String)
        }
        _ => Ok(Cell::String(str.to_owned())),
    }
}

/// Strips the explicit dimensions prefix from an array literal, if present.
///
/// Postgres prefixes array output with dimensions whenever a lower bound is not
/// 1, e.g. `[0:1]={7,8}`. [`ArrayCell`] stores one-dimensional arrays as
/// ordered elements without subscript bounds, so the prefix syntax is validated
/// and its bounds are intentionally discarded. More than one dimension group
/// means a multidimensional value, which [`ArrayCell`] cannot represent and the
/// codec rejects.
fn strip_array_dimensions_prefix(input: &str) -> EtlResult<&str> {
    // Skips an optionally negative ASCII integer, returning the index just past
    // it, or `None` when no digits are present.
    fn skip_integer(bytes: &[u8], mut index: usize) -> Option<usize> {
        if bytes.get(index) == Some(&b'-') {
            index += 1;
        }

        let digits_start = index;
        while matches!(bytes.get(index), Some(b'0'..=b'9')) {
            index += 1;
        }

        (index > digits_start).then_some(index)
    }

    let bytes = input.as_bytes();
    if bytes.first() != Some(&b'[') {
        return Ok(input);
    }

    let malformed = || {
        etl_error!(
            ErrorKind::ConversionError,
            "Array input has a malformed dimensions prefix"
        )
    };

    let mut groups = 0usize;
    let mut index = 0usize;
    while bytes.get(index) == Some(&b'[') {
        let after_lower = skip_integer(bytes, index + 1).ok_or_else(malformed)?;
        if bytes.get(after_lower) != Some(&b':') {
            return Err(malformed());
        }

        let after_upper = skip_integer(bytes, after_lower + 1).ok_or_else(malformed)?;
        if bytes.get(after_upper) != Some(&b']') {
            return Err(malformed());
        }

        index = after_upper + 1;
        groups += 1;
    }

    if bytes.get(index) != Some(&b'=') {
        return Err(malformed());
    }

    if groups > 1 {
        bail!(
            ErrorKind::ConversionError,
            "Multidimensional array input is not supported"
        );
    }

    // The prefix is all ASCII, so `index + 1` is a character boundary.
    input.get(index + 1..).ok_or_else(malformed)
}

/// Parses Postgres array literal syntax into a typed [`ArrayCell`].
///
/// This function handles Postgres's array format with curly braces, comma
/// separation, and proper quoting. It supports null values (unquoted "null"),
/// escaped characters within quoted strings, an explicit dimensions prefix
/// (e.g. `[0:1]={7,8}`), and passes non-null elements to the provided parser.
///
/// The parser correctly handles quote escaping, comma separation within quotes,
/// and distinguishes between null values and the string "null".
/// Multidimensional values are rejected because [`ArrayCell`] is
/// one-dimensional.
fn parse_cell_from_postgres_text_array<P, M, T>(str: &str, parse: P, m: M) -> EtlResult<Cell>
where
    P: FnMut(&str) -> EtlResult<T>,
    M: FnOnce(Vec<Option<T>>) -> ArrayCell,
{
    parse_cell_from_postgres_text_array_with_delimiter(str, b',', parse, m)
}

/// Parses Postgres array literal syntax whose elements are separated by
/// `delimiter`.
///
/// Postgres separates array elements with the element type's
/// `pg_type.typdelim`, which is `,` for every built-in type except `box`.
///
/// Elements without quotes or escapes are passed to `parse` as slices of
/// `str`; only quoted or escaped elements are decoded into a scratch buffer.
fn parse_cell_from_postgres_text_array_with_delimiter<P, M, T>(
    str: &str,
    delimiter: u8,
    mut parse: P,
    m: M,
) -> EtlResult<Cell>
where
    P: FnMut(&str) -> EtlResult<T>,
    M: FnOnce(Vec<Option<T>>) -> ArrayCell,
{
    let str = strip_array_dimensions_prefix(str)?;

    if str.len() < 2 {
        bail!(ErrorKind::ConversionError, "Array input too short");
    }

    if !str.starts_with('{') || !str.ends_with('}') {
        bail!(ErrorKind::ConversionError, "Array input missing braces");
    }

    let body = &str[1..(str.len() - 1)];
    let bytes = body.as_bytes();
    let mut res = vec![];

    if body.is_empty() {
        return Ok(Cell::Array(m(res)));
    }

    // Scratch value for quoted or escaped elements; plain elements borrow from
    // `body`.
    let mut element_buffer = String::new();
    let mut pos = 0;

    loop {
        let element_start = pos;
        // First unbuffered byte after the last quote or escape. Quotes,
        // escapes, and delimiters are ASCII, so these offsets stay on
        // UTF-8 boundaries.
        let mut literal_start = element_start;
        let mut buffered = false;
        let mut in_quotes = false;
        let mut quoted = false;
        let mut unterminated_escape = false;

        let element_end = loop {
            let Some(&byte) = bytes.get(pos) else {
                break pos;
            };

            match byte {
                b'"' | b'\\' => {
                    if !buffered {
                        element_buffer.clear();
                        buffered = true;
                    }
                    element_buffer.push_str(&body[literal_start..pos]);
                    pos += 1;

                    if byte == b'"' {
                        quoted |= !in_quotes;
                        in_quotes = !in_quotes;
                    } else {
                        // The escaped character is kept as is, even when it is
                        // a quote, a delimiter, or a
                        // non-ASCII character.
                        let Some(escaped) = body[pos..].chars().next() else {
                            unterminated_escape = true;
                            break pos;
                        };
                        element_buffer.push(escaped);
                        pos += escaped.len_utf8();
                    }

                    literal_start = pos;
                }
                // The outer braces are stripped before the loop, so an unquoted brace in the
                // body can only come from a nested array, which `ArrayCell` cannot represent.
                b'{' | b'}' if !in_quotes => {
                    bail!(
                        ErrorKind::ConversionError,
                        "Multidimensional array input is not supported"
                    );
                }
                byte if byte == delimiter && !in_quotes => break pos,
                _ => pos += 1,
            }
        };

        if in_quotes {
            bail!(
                ErrorKind::ConversionError,
                "Array input contains an unterminated quote"
            );
        }

        if unterminated_escape {
            bail!(
                ErrorKind::ConversionError,
                "Array input contains an unterminated escape"
            );
        }

        let element = if buffered {
            element_buffer.push_str(&body[literal_start..element_end]);
            element_buffer.as_str()
        } else {
            &body[element_start..element_end]
        };

        // PostgreSQL treats unquoted `NULL` as a null array element, while
        // quoted `"NULL"` is just the literal string. Keep that distinction.
        let val = if !quoted && element.eq_ignore_ascii_case("null") {
            None
        } else {
            Some(parse(element)?)
        };
        res.push(val);

        if element_end == bytes.len() {
            break;
        }
        pos = element_end + 1;
    }

    Ok(Cell::Array(m(res)))
}

/// Parse the Postgres text output `text` of a column of type `typ` into an etl [`Cell`], exactly as
/// etl's apply worker does for a streamed value.
pub(crate) fn parse_cell(typ: &Type, text: &str) -> EtlResult<Cell> {
    parse_cell_from_postgres_text(typ, text)
}

// ---- tests from bool.rs ----

#[cfg(test)]
mod bool_tests {
    use super::*;
    use etl::error::ErrorKind;

    #[test]
    fn parse_bool_accepts_postgres_text_values() {
        assert!(parse_bool("t").unwrap());
        assert!(!parse_bool("f").unwrap());
    }

    #[test]
    fn parse_bool_rejects_other_values_with_a_generic_error() {
        let invalid_values = [
            "", "true", "false", "0", "1", "T", "F", " t", "t ", " f ", "t\n", "f\t", "t\0", "🤔",
            "ÿ", "tt", "tf", "ft", "ff",
        ];

        for value in invalid_values {
            let err = parse_bool(value).unwrap_err();

            assert_eq!(err.kind(), ErrorKind::InvalidData, "value: {value:?}");
            assert_eq!(
                err.description(),
                Some("Invalid boolean value"),
                "value: {value:?}"
            );
            assert_eq!(
                err.detail(),
                Some("Boolean value must be 't' or 'f'"),
                "value: {value:?}"
            );
        }
    }
}

// ---- tests from hex.rs ----

#[cfg(test)]
mod hex_tests {
    use super::*;
    use etl::error::ErrorKind;

    #[test]
    fn parse_bytea_hex_accepts_valid_values() {
        let cases: &[(&str, &[u8])] = &[
            ("\\x", &[]),
            ("\\x41", &[0x41]),
            ("\\x48656c6c6f", b"Hello"),
            ("\\x0000", &[0x00, 0x00]),
            ("\\xffff", &[0xff, 0xff]),
            ("\\xaBcD", &[0xab, 0xcd]),
            (
                "\\x0123456789abcdef",
                &[0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
            ),
            ("\\x00010203040506070809", &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        ];

        for (value, expected) in cases {
            assert_eq!(
                parse_bytea_hex_string(value).unwrap(),
                *expected,
                "value: {value:?}"
            );
        }
    }

    #[test]
    fn parse_bytea_hex_rejects_malformed_values() {
        let cases = [
            ("", "Missing '\\x' prefix"),
            ("0x41", "Missing '\\x' prefix"),
            ("\\", "Missing '\\x' prefix"),
            ("aé", "Missing '\\x' prefix"),
            ("\\x4", "Odd number of hexadecimal digits"),
            ("\\x4g", "Invalid hexadecimal digit"),
            ("\\x 1", "Invalid hexadecimal digit"),
            ("\\xaéa", "Invalid hexadecimal digit"),
            ("\\x🤔🤔", "Invalid hexadecimal digit"),
        ];

        for (value, expected_detail) in cases {
            let err = parse_bytea_hex_string(value).unwrap_err();

            assert_eq!(err.kind(), ErrorKind::ConversionError, "value: {value:?}");
            assert_eq!(err.detail(), Some(expected_detail), "value: {value:?}");
        }
    }
}

// ---- tests from time.rs ----

#[cfg(test)]
mod time_tests {
    use chrono::{NaiveTime, Timelike};

    use super::*;
    use etl_postgres::time::PgTime;

    #[test]
    fn date_fast_path_matches_chrono_for_iso_dates() {
        for value in ["2023-12-25", "0001-01-01", "9999-12-31", "2024-02-29"] {
            assert_eq!(
                parse_finite_date(value).unwrap(),
                NaiveDate::parse_from_str(value, DATE_FORMAT).unwrap(),
                "value: {value}"
            );
        }
    }

    #[test]
    fn date_falls_back_for_non_iso_shapes() {
        // Single-digit components are chrono-only shapes.
        assert_eq!(
            parse_finite_date("2023-1-01").unwrap(),
            NaiveDate::parse_from_str("2023-1-01", DATE_FORMAT).unwrap()
        );

        // Chrono's `%Y` requires a `+` prefix for years above 4 digits, so the
        // fallback rejects this exactly like the previous direct parse did.
        assert!(parse_finite_date("12023-01-01").is_err());
        assert!(parse_finite_date("2023-13-01").is_err());
        assert!(parse_finite_date("2023-02-30").is_err());
        assert!(parse_finite_date("2023-12-25 BC").is_err());
        assert!(parse_finite_date("2023-1é-01").is_err());
        assert!(parse_finite_date("not-a-date").is_err());
        assert!(parse_finite_date("").is_err());
    }

    #[test]
    fn time_fast_path_matches_chrono_for_iso_times() {
        for value in [
            "00:00:00",
            "23:59:59",
            "14:30:45.1",
            "14:30:45.123",
            "14:30:45.123456",
            "12:00:00.5",
        ] {
            assert_eq!(
                parse_finite_time(value).unwrap(),
                NaiveTime::parse_from_str(value, TIME_FORMAT).unwrap(),
                "value: {value}"
            );
        }
    }

    #[test]
    fn time_falls_back_for_non_iso_shapes() {
        // Leap seconds only parse through chrono.
        assert_eq!(
            parse_finite_time("23:59:60").unwrap(),
            NaiveTime::parse_from_str("23:59:60", TIME_FORMAT).unwrap()
        );

        // Chrono's `%.f` accepts more than nine fractional digits, so the
        // fallback keeps accepting them exactly like the previous direct parse
        // did.
        assert_eq!(
            parse_finite_time("12:30:45.1234567890").unwrap(),
            NaiveTime::parse_from_str("12:30:45.1234567890", TIME_FORMAT).unwrap()
        );

        assert!(parse_finite_time("24:00:00").is_err());
        assert!(parse_finite_time("12:61:00").is_err());
        assert!(parse_finite_time("12:30:45.").is_err());
        assert!(parse_finite_time("12:30:45extra").is_err());
        assert!(parse_finite_time("12:30:4é").is_err());
        assert!(parse_finite_time("invalid").is_err());
    }

    #[test]
    fn timestamp_fast_path_matches_chrono_for_iso_timestamps() {
        for value in [
            "2023-12-25 14:30:45",
            "2023-12-25 14:30:45.123",
            "2023-12-25 14:30:45.123456",
            "1970-01-01 00:00:00",
        ] {
            assert_eq!(
                parse_finite_timestamp(value).unwrap(),
                NaiveDateTime::parse_from_str(value, TIMESTAMP_FORMAT).unwrap(),
                "value: {value}"
            );
        }
    }

    #[test]
    fn timestamp_falls_back_for_non_iso_shapes() {
        assert_eq!(
            parse_finite_timestamp("2023-12-25 23:59:60").unwrap(),
            NaiveDateTime::parse_from_str("2023-12-25 23:59:60", TIMESTAMP_FORMAT).unwrap()
        );
        assert_eq!(
            parse_finite_timestamp("2023-12-25 12:30:45.1234567890").unwrap(),
            NaiveDateTime::parse_from_str("2023-12-25 12:30:45.1234567890", TIMESTAMP_FORMAT)
                .unwrap()
        );

        assert!(parse_finite_timestamp("2023-12-25T14:30:45").is_err());
        assert!(parse_finite_timestamp("2023-12-25 14:30").is_err());
        assert!(parse_finite_timestamp("2023-12-25 14:30:45 tail").is_err());
        assert!(parse_finite_timestamp("2023-12-25 12:30:4é").is_err());
        assert!(parse_finite_timestamp("").is_err());
    }

    #[test]
    fn timetz_parses_via_shared_type() {
        let value = parse_postgres_timetz("12:30:00.123456+02:30").unwrap();

        assert_eq!(
            value.time(),
            PgTime::Value(NaiveTime::from_hms_micro_opt(12, 30, 0, 123_456).unwrap())
        );
        assert_eq!(value.offset().local_minus_utc(), 9_000);
    }

    #[test]
    fn timetz_rejects_invalid_values() {
        assert!(parse_postgres_timetz("12:30:00").is_err());
        assert!(parse_postgres_timetz("24:00:00.000001+00").is_err());
        assert!(parse_postgres_timetz("12:30:00+16").is_err());
    }

    #[test]
    fn timestamptz_parses_supported_offset_forms() {
        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+02").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 7_200);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+0230").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_000);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+023015").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_015);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+02:30").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_000);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+02:30:15").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_015);
    }

    #[test]
    fn timestamptz_preserves_local_time_before_utc_normalization() {
        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00.123456-07:30").unwrap();

        assert_eq!(datetime.time().hour(), 12);
        assert_eq!(datetime.time().minute(), 30);
        assert_eq!(datetime.time().second(), 0);
        assert_eq!(datetime.time().nanosecond(), 123_456_000);
        assert_eq!(datetime.offset().local_minus_utc(), -27_000);
    }

    #[test]
    fn timestamptz_parses_postgres_offset_boundary() {
        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+15:59:59").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 57_599);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00-15:59:59").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), -57_599);
    }

    #[test]
    fn timestamptz_rejects_invalid_values() {
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+16").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+16:00").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+15:60").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+15:59:60").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+1").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+01:02:03:04").is_err());
    }

    #[test]
    fn timestamptz_distinguishes_chrono_and_offset_errors() {
        assert!(matches!(
            parse_finite_timestamptz("2026-99-01 12:30:00+00").unwrap_err(),
            ParseTimeError::Chrono(_)
        ));
        assert_eq!(
            parse_finite_timestamptz("2026-01-01 12:30:00+16").unwrap_err(),
            ParseTimeError::InvalidSyntax
        );
    }
    #[test]
    fn special_temporal_values_preserve_meaning() {
        for (text, date, timestamp) in [
            ("infinity", Date::PosInfinity, Timestamp::PosInfinity),
            ("-infinity", Date::NegInfinity, Timestamp::NegInfinity),
        ] {
            assert_eq!(parse_postgres_date(text).unwrap(), date);
            assert_eq!(parse_postgres_timestamp(text).unwrap(), timestamp);
            assert!(matches!(
                parse_postgres_timestamptz(text).unwrap(),
                Timestamp::PosInfinity | Timestamp::NegInfinity
            ));
        }
        for (text, year) in [
            ("0001-02-29 BC", 0),
            ("0044-02-01 BC", -43),
            ("12023-02-01", 12023),
        ] {
            let day = if year == 0 { 29 } else { 1 };
            assert_eq!(
                parse_postgres_date(text).unwrap(),
                Date::Value(NaiveDate::from_ymd_opt(year, 2, day).unwrap())
            );
        }
        assert_eq!(
            parse_postgres_timestamptz("0001-01-01 00:30:00+01 BC").unwrap(),
            Timestamp::Value(
                NaiveDate::from_ymd_opt(-1, 12, 31)
                    .unwrap()
                    .and_hms_opt(23, 30, 0)
                    .unwrap()
                    .and_utc()
            )
        );
        assert_eq!(
            parse_postgres_time("24:00:00.000000").unwrap(),
            PgTime::EndOfDay
        );
        assert_ne!(
            parse_postgres_time("24:00:00").unwrap(),
            parse_postgres_time("00:00:00").unwrap()
        );
        let time = parse_postgres_timetz("24:00:00+02:30:15").unwrap();
        assert_eq!(time.time(), PgTime::EndOfDay);
        assert_eq!(time.to_string(), "24:00:00+02:30:15");
    }

    #[test]
    fn special_temporal_parsers_reject_malformed_and_out_of_range_values() {
        for value in [
            "",
            "é",
            "infinityx",
            "0000-01-01",
            "0000-01-01 BC",
            "999999999999-01-01 BC",
            "300000-01-01",
            "0001-02-29",
            "0001-0é-01 BC",
        ] {
            assert!(parse_postgres_date(value).is_err());
        }
        for value in [
            "24:00:00.000001",
            "24:00:01",
            "24:01:00",
            "24:00:00.",
            "24:00:00.é",
            "25:00:00",
        ] {
            assert!(parse_postgres_time(value).is_err());
        }
        assert!(parse_postgres_timestamp("270000-01-01 00:00:00").is_err());
        assert!(parse_postgres_timestamptz("270000-01-01 00:00:00+00").is_err());
        assert!(parse_postgres_timestamptz("0001-01-01 00:00:00+16 BC").is_err());
    }
}

// ---- tests from text.rs ----

#[cfg(test)]
mod text_tests {
    use chrono::{Datelike, NaiveDateTime, NaiveTime, Timelike};
    use etl_postgres::numeric::PgNumeric;

    use super::*;
    use etl::error::Retryability;

    /// Builds a JSON value nesting `depth` empty arrays.
    fn nested_json_array(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    #[test]
    fn parse_text_array_quoted_null_as_string() {
        let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{\"a\",\"null\"}").unwrap();
        match cell {
            Cell::Array(ArrayCell::String(v)) => {
                assert_eq!(v, vec![Some("a".to_owned()), Some("null".to_owned())]);
            }
            _ => panic!("unexpected cell"),
        }
    }

    #[test]
    fn parse_text_array_unquoted_null_is_parsed_correctly() {
        let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{a,NULL}").unwrap();
        match cell {
            Cell::Array(ArrayCell::String(v)) => {
                assert_eq!(v, vec![Some("a".to_owned()), None]);
            }
            _ => panic!("unexpected cell"),
        }
    }

    #[test]
    fn parse_numeric_array_with_parsing_error() {
        // This should return an error because "invalid" cannot be parsed as a
        // number
        let result = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,invalid,3}");
        assert!(result.is_err());
        // The error should be a parsing error, not related to NULL handling
        let error = result.unwrap_err();
        assert!(!error.to_string().contains("NULL"));
    }

    #[test]
    fn parse_array_with_shifted_lower_bound_skips_dimensions_prefix() {
        let cell = parse_cell_from_postgres_text(&Type::INT8_ARRAY, "[0:1]={7,8}").unwrap();
        assert_eq!(cell, Cell::Array(ArrayCell::I64(vec![Some(7), Some(8)])));

        let cell = parse_cell_from_postgres_text(&Type::INT8_ARRAY, "[-3:-2]={7,NULL}").unwrap();
        assert_eq!(cell, Cell::Array(ArrayCell::I64(vec![Some(7), None])));

        let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "[3:3]={\"a b\"}").unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![Some("a b".to_owned())]))
        );
    }

    #[test]
    fn parse_array_with_malformed_dimensions_prefix_fails() {
        for input in [
            "[",
            "[]={1}",
            "[0:1",
            "[0:1]",
            "[0:1]{1,2}",
            "[0:1={1,2}",
            "[:1]={1}",
            "[0:]={1}",
            "[a:b]={1}",
            "[0--1:1]={1}",
            "[0:1]=",
        ] {
            let result = parse_cell_from_postgres_text(&Type::INT8_ARRAY, input);
            assert!(result.is_err(), "input {input:?} was accepted");
        }
    }

    #[test]
    fn parse_multidimensional_array_fails() {
        // Nested unquoted braces, with and without a dimensions prefix. The
        // text[] cases are regression tests for silent corruption: the flat
        // parser used to return the inner braces as element content, turning
        // `{{NULL},{NULL}}` into two non-null `"{NULL}"` strings.
        for input in ["{{1,2},{3,4}}", "[1:2][1:2]={{1,2},{3,4}}", "{{1}}"] {
            let result = parse_cell_from_postgres_text(&Type::INT8_ARRAY, input);
            assert!(result.is_err(), "input {input:?} was accepted");
        }

        for input in ["{{NULL},{NULL}}", "{{a,b},{c,d}}", "{a,{b}}", "{a}}"] {
            let result = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, input);
            assert!(result.is_err(), "input {input:?} was accepted");
        }
    }

    #[test]
    fn parse_array_with_quoted_braces_is_not_multidimensional() {
        let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{\"{\",\"}\"}").unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![
                Some("{".to_owned()),
                Some("}".to_owned())
            ]))
        );

        let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{\"{a,b}\"}").unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![Some("{a,b}".to_owned())]))
        );
    }

    #[test]
    fn try_from_str_bool() {
        let cell = parse_cell_from_postgres_text(&Type::BOOL, "t").unwrap();
        assert_eq!(cell, Cell::Bool(true));

        let cell = parse_cell_from_postgres_text(&Type::BOOL, "f").unwrap();
        assert_eq!(cell, Cell::Bool(false));

        assert!(parse_cell_from_postgres_text(&Type::BOOL, "invalid").is_err());
    }

    #[test]
    fn try_from_str_integers() {
        let cell = parse_cell_from_postgres_text(&Type::INT2, "123").unwrap();
        assert_eq!(cell, Cell::I16(123));

        let cell = parse_cell_from_postgres_text(&Type::INT4, "-456").unwrap();
        assert_eq!(cell, Cell::I32(-456));

        let cell = parse_cell_from_postgres_text(&Type::INT8, "9223372036854775807").unwrap();
        assert_eq!(cell, Cell::I64(9223372036854775807));

        let cell = parse_cell_from_postgres_text(&Type::OID, "12345").unwrap();
        assert_eq!(cell, Cell::U32(12345));
    }

    #[test]
    fn try_from_str_integer_boundaries() {
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT2, "-32768").unwrap(),
            Cell::I16(i16::MIN)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT2, "32767").unwrap(),
            Cell::I16(i16::MAX)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT4, "-2147483648").unwrap(),
            Cell::I32(i32::MIN)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT4, "2147483647").unwrap(),
            Cell::I32(i32::MAX)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT8, "-9223372036854775808").unwrap(),
            Cell::I64(i64::MIN)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT8, "9223372036854775807").unwrap(),
            Cell::I64(i64::MAX)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::OID, "4294967295").unwrap(),
            Cell::U32(u32::MAX)
        );
    }

    #[test]
    fn try_from_str_integer_overflow() {
        assert!(parse_cell_from_postgres_text(&Type::INT2, "99999").is_err());
        assert!(parse_cell_from_postgres_text(&Type::INT4, "9999999999").is_err());
        assert!(parse_cell_from_postgres_text(&Type::INT8, "9223372036854775808").is_err());
        assert!(parse_cell_from_postgres_text(&Type::INT8, "-9223372036854775809").is_err());
        assert!(parse_cell_from_postgres_text(&Type::OID, "-1").is_err());
        assert!(parse_cell_from_postgres_text(&Type::OID, "4294967296").is_err());
    }

    #[test]
    fn try_from_str_integer_array_boundaries() {
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT2_ARRAY, "{-32768,32767,NULL}").unwrap(),
            Cell::Array(ArrayCell::I16(vec![Some(i16::MIN), Some(i16::MAX), None]))
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{-2147483648,2147483647,NULL}")
                .unwrap(),
            Cell::Array(ArrayCell::I32(vec![Some(i32::MIN), Some(i32::MAX), None]))
        );
        assert_eq!(
            parse_cell_from_postgres_text(
                &Type::INT8_ARRAY,
                "{-9223372036854775808,9223372036854775807,NULL}",
            )
            .unwrap(),
            Cell::Array(ArrayCell::I64(vec![Some(i64::MIN), Some(i64::MAX), None]))
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::OID_ARRAY, "{0,4294967295,NULL}").unwrap(),
            Cell::Array(ArrayCell::U32(vec![Some(0), Some(u32::MAX), None]))
        );
    }

    #[test]
    fn try_from_str_floats() {
        let cell = parse_cell_from_postgres_text(&Type::FLOAT4, "3.15").unwrap();
        assert_eq!(cell, Cell::F32(3.15));

        let cell = parse_cell_from_postgres_text(&Type::FLOAT8, "-2.818").unwrap();
        assert_eq!(cell, Cell::F64(-2.818));

        let cell = parse_cell_from_postgres_text(&Type::FLOAT4, "inf").unwrap();
        assert_eq!(cell, Cell::F32(f32::INFINITY));

        let cell = parse_cell_from_postgres_text(&Type::FLOAT8, "NaN").unwrap();
        assert!(matches!(cell, Cell::F64(val) if val.is_nan()));
    }

    #[test]
    fn try_from_str_float_boundaries() {
        assert_eq!(
            parse_cell_from_postgres_text(&Type::FLOAT4, "3.4028235e38").unwrap(),
            Cell::F32(f32::MAX)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::FLOAT4, "-3.4028235e38").unwrap(),
            Cell::F32(-f32::MAX)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::FLOAT8, "1.7976931348623157e308").unwrap(),
            Cell::F64(f64::MAX)
        );
        assert_eq!(
            parse_cell_from_postgres_text(&Type::FLOAT8, "-1.7976931348623157e308").unwrap(),
            Cell::F64(-f64::MAX)
        );
    }

    #[test]
    fn try_from_str_float_array_boundaries() {
        let cell = parse_cell_from_postgres_text(
            &Type::FLOAT4_ARRAY,
            "{-3.4028235e38,3.4028235e38,NaN,Infinity,-Infinity,NULL}",
        )
        .unwrap();
        if let Cell::Array(ArrayCell::F32(values)) = cell {
            assert_eq!(values[0], Some(-f32::MAX));
            assert_eq!(values[1], Some(f32::MAX));
            assert!(values[2].is_some_and(f32::is_nan));
            assert_eq!(values[3], Some(f32::INFINITY));
            assert_eq!(values[4], Some(f32::NEG_INFINITY));
            assert_eq!(values[5], None);
        } else {
            panic!("Expected FLOAT4 array");
        }

        let cell = parse_cell_from_postgres_text(
            &Type::FLOAT8_ARRAY,
            "{-1.7976931348623157e308,1.7976931348623157e308,NaN,Infinity,-Infinity,NULL}",
        )
        .unwrap();
        if let Cell::Array(ArrayCell::F64(values)) = cell {
            assert_eq!(values[0], Some(-f64::MAX));
            assert_eq!(values[1], Some(f64::MAX));
            assert!(values[2].is_some_and(f64::is_nan));
            assert_eq!(values[3], Some(f64::INFINITY));
            assert_eq!(values[4], Some(f64::NEG_INFINITY));
            assert_eq!(values[5], None);
        } else {
            panic!("Expected FLOAT8 array");
        }
    }

    #[test]
    fn try_from_str_string_types() {
        let test_string = "Hello, World!";

        let cell = parse_cell_from_postgres_text(&Type::TEXT, test_string).unwrap();
        assert_eq!(cell, Cell::String(test_string.to_owned()));

        let cell = parse_cell_from_postgres_text(&Type::VARCHAR, test_string).unwrap();
        assert_eq!(cell, Cell::String(test_string.to_owned()));

        let cell = parse_cell_from_postgres_text(&Type::CHAR, test_string).unwrap();
        assert_eq!(cell, Cell::String(test_string.to_owned()));

        let cell = parse_cell_from_postgres_text(&Type::MONEY, "$1,234.56").unwrap();
        assert_eq!(cell, Cell::String("$1,234.56".to_owned()));
    }

    #[test]
    fn try_from_str_numeric() {
        let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "123.45").unwrap();
        if let Cell::Numeric(num) = cell {
            assert_eq!(num.to_string(), "123.45");
        } else {
            panic!("Expected Numeric cell");
        }

        let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "NaN").unwrap();
        assert_eq!(cell, Cell::Numeric(PgNumeric::NaN));

        let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "Infinity").unwrap();
        assert_eq!(cell, Cell::Numeric(PgNumeric::PositiveInfinity));

        let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "-Infinity").unwrap();
        assert_eq!(cell, Cell::Numeric(PgNumeric::NegativeInfinity));
    }

    #[test]
    fn try_from_str_numeric_postgres_range_boundaries() {
        let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "1e131071").unwrap();
        if let Cell::Numeric(PgNumeric::Value {
            weight,
            scale,
            digits,
            ..
        }) = cell
        {
            assert_eq!(weight, i16::MAX);
            assert_eq!(scale, 0);
            assert_eq!(digits, vec![1000]);
        } else {
            panic!("Expected Numeric cell");
        }

        let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "1e-16383").unwrap();
        if let Cell::Numeric(PgNumeric::Value {
            weight,
            scale,
            digits,
            ..
        }) = cell
        {
            assert_eq!(weight, -4096);
            assert_eq!(scale, 16_383);
            assert_eq!(digits, vec![10]);
        } else {
            panic!("Expected Numeric cell");
        }

        assert!(parse_cell_from_postgres_text(&Type::NUMERIC, "1e131072").is_err());
        assert!(parse_cell_from_postgres_text(&Type::NUMERIC, "1e-16384").is_err());
    }

    #[test]
    fn try_from_str_numeric_array_special_values() {
        let cell =
            parse_cell_from_postgres_text(&Type::NUMERIC_ARRAY, "{-Infinity,NaN,NULL,123.45}")
                .unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::Numeric(vec![
                Some(PgNumeric::NegativeInfinity),
                Some(PgNumeric::NaN),
                None,
                Some("123.45".parse().unwrap()),
            ]))
        );
    }

    #[test]
    fn try_from_str_bytea() {
        let cell = parse_cell_from_postgres_text(&Type::BYTEA, "\\x48656c6c6f").unwrap();
        assert_eq!(cell, Cell::Bytes(b"Hello".to_vec()));

        assert!(parse_cell_from_postgres_text(&Type::BYTEA, "invalid").is_err());
    }

    #[test]
    fn try_from_str_dates() {
        let cell = parse_cell_from_postgres_text(&Type::DATE, "2023-12-25").unwrap();
        if let Cell::Date(Date::Value(date)) = cell {
            assert_eq!(date.year(), 2023);
            assert_eq!(date.month(), 12);
            assert_eq!(date.day(), 25);
        } else {
            panic!("Expected Date cell");
        }

        assert!(parse_cell_from_postgres_text(&Type::DATE, "invalid-date").is_err());
    }

    #[test]
    fn try_from_str_time() {
        let cell = parse_cell_from_postgres_text(&Type::TIME, "14:30:45.123").unwrap();
        if let Cell::Time(PgTime::Value(time)) = cell {
            assert_eq!(time.hour(), 14);
            assert_eq!(time.minute(), 30);
            assert_eq!(time.second(), 45);
        } else {
            panic!("Expected Time cell");
        }

        assert!(parse_cell_from_postgres_text(&Type::TIME, "invalid-time").is_err());
    }

    #[test]
    fn try_from_str_timetz() {
        let cell = parse_cell_from_postgres_text(&Type::TIMETZ, "14:30:45.123+02").unwrap();
        if let Cell::TimeTz(time) = cell {
            assert_eq!(time.to_string(), "14:30:45.123+02");
        } else {
            panic!("Expected TimeTz cell");
        }

        let cell =
            parse_cell_from_postgres_text(&Type::TIMETZ_ARRAY, r#"{"14:30:45+02",NULL}"#).unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::TimeTz(vec![
                Some("14:30:45+02".parse().unwrap()),
                None,
            ]))
        );

        assert!(parse_cell_from_postgres_text(&Type::TIMETZ, "invalid-time").is_err());
    }

    #[test]
    fn try_from_str_timestamp() {
        let cell =
            parse_cell_from_postgres_text(&Type::TIMESTAMP, "2023-12-25 14:30:45.123").unwrap();
        if let Cell::Timestamp(Timestamp::Value(ts)) = cell {
            assert_eq!(ts.date().year(), 2023);
            assert_eq!(ts.time().hour(), 14);
        } else {
            panic!("Expected TimeStamp cell");
        }
    }

    #[test]
    fn try_from_str_timestamptz() {
        let cell =
            parse_cell_from_postgres_text(&Type::TIMESTAMPTZ, "2023-12-25 14:30:45.123+00:00")
                .unwrap();
        if let Cell::TimestampTz(Timestamp::Value(ts)) = cell {
            assert_eq!(ts.year(), 2023);
        } else {
            panic!("Expected TimeStampTz cell");
        }

        let cell = parse_cell_from_postgres_text(&Type::TIMESTAMPTZ, "2023-12-25 14:30:45.123+00")
            .unwrap();
        assert!(matches!(cell, Cell::TimestampTz(_)));

        let cell =
            parse_cell_from_postgres_text(&Type::TIMESTAMPTZ, "2023-12-25 14:30:45.123+00:00:15")
                .unwrap();
        assert!(matches!(cell, Cell::TimestampTz(_)));
    }

    #[test]
    fn try_from_str_temporal_arrays() {
        assert_eq!(
            parse_cell_from_postgres_text(&Type::DATE_ARRAY, "{2023-12-25,NULL,2024-02-29}")
                .unwrap(),
            Cell::Array(ArrayCell::Date(vec![
                Some(Date::Value("2023-12-25".parse().unwrap())),
                None,
                Some(Date::Value("2024-02-29".parse().unwrap())),
            ]))
        );

        assert_eq!(
            parse_cell_from_postgres_text(&Type::TIME_ARRAY, r#"{"14:30:45.123",NULL}"#).unwrap(),
            Cell::Array(ArrayCell::Time(vec![
                Some(PgTime::Value(
                    NaiveTime::parse_from_str("14:30:45.123", TIME_FORMAT).unwrap()
                )),
                None,
            ]))
        );

        assert_eq!(
            parse_cell_from_postgres_text(
                &Type::TIMESTAMP_ARRAY,
                r#"{"2023-12-25 14:30:45.123",NULL}"#,
            )
            .unwrap(),
            Cell::Array(ArrayCell::Timestamp(vec![
                Some(Timestamp::Value(
                    NaiveDateTime::parse_from_str("2023-12-25 14:30:45.123", TIMESTAMP_FORMAT,)
                        .unwrap()
                )),
                None,
            ]))
        );
    }

    #[test]
    fn try_from_str_uuid() {
        let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
        let cell = parse_cell_from_postgres_text(&Type::UUID, uuid_str).unwrap();
        if let Cell::Uuid(uuid) = cell {
            assert_eq!(uuid.to_string(), uuid_str);
        } else {
            panic!("Expected Uuid cell");
        }

        assert!(parse_cell_from_postgres_text(&Type::UUID, "invalid-uuid").is_err());
    }

    #[test]
    fn try_from_str_json() {
        let json_str = r#"{"key": "value", "number": 42}"#;
        let cell = parse_cell_from_postgres_text(&Type::JSON, json_str).unwrap();
        if let Cell::Json(json) = cell {
            assert_eq!(json["key"], "value");
            assert_eq!(json["number"], 42);
        } else {
            panic!("Expected Json cell");
        }

        let cell = parse_cell_from_postgres_text(&Type::JSONB, json_str).unwrap();
        assert!(matches!(cell, Cell::Json(_)));

        assert!(parse_cell_from_postgres_text(&Type::JSON, "invalid json").is_err());
    }

    #[test]
    fn try_from_str_json_accepts_wide_number_literals() {
        let json_str = r#"{"value":1e309}"#;
        let cell = parse_cell_from_postgres_text(&Type::JSON, json_str).unwrap();
        if let Cell::Json(json) = cell {
            assert_eq!(json.to_string(), r#"{"value":1e+309}"#);
        } else {
            panic!("Expected Json cell");
        }

        let cell = parse_cell_from_postgres_text(&Type::JSONB, json_str).unwrap();
        assert!(matches!(cell, Cell::Json(_)));
    }

    #[test]
    fn json_at_nesting_limit_decodes() {
        let json_str = nested_json_array(MAX_JSON_NESTING_DEPTH);
        for typ in [Type::JSON, Type::JSONB] {
            let cell = parse_cell_from_postgres_text(&typ, &json_str).unwrap();
            assert!(matches!(cell, Cell::Json(_)));
        }
    }

    #[test]
    fn json_past_nesting_limit_is_an_unsupported_source_value() {
        let json_str = nested_json_array(MAX_JSON_NESTING_DEPTH + 1);
        let json_array_str = format!("{{\"{json_str}\"}}");
        for (typ, input) in [
            (Type::JSON, json_str.as_str()),
            (Type::JSONB, json_str.as_str()),
            (Type::JSON_ARRAY, json_array_str.as_str()),
            (Type::JSONB_ARRAY, json_array_str.as_str()),
        ] {
            let error = parse_cell_from_postgres_text(&typ, input).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::UnsupportedSourceValue, "{typ}");
            assert_eq!(error.retryability(), Retryability::Permanent, "{typ}");
        }
    }

    /// An escaped backslash ends its escape, so the closing quote after it
    /// ends the string and the containers that follow count as nesting.
    #[test]
    fn json_past_nesting_limit_after_escaped_backslash_is_an_unsupported_source_value() {
        let input = format!("[\"\\\\\", {}]", nested_json_array(MAX_JSON_NESTING_DEPTH));
        let error = parse_cell_from_postgres_text(&Type::JSON, &input).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedSourceValue);
    }

    /// Brackets inside strings are not nesting, so malformed JSON with deep
    /// brackets in a string stays a deserialization error.
    #[test]
    fn malformed_json_with_brackets_in_strings_is_a_deserialization_error() {
        let open = "[".repeat(MAX_JSON_NESTING_DEPTH + 1);
        for input in [
            format!("[\"{open}\" oops]"),
            format!("[\"\\\"{open}\""),
            format!("\"{open}"),
        ] {
            let error = parse_cell_from_postgres_text(&Type::JSON, &input).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::DeserializationError, "{input}");
        }
    }

    #[test]
    fn parse_array_basic() {
        let cell = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,2,3}").unwrap();
        match cell {
            Cell::Array(ArrayCell::I32(v)) => {
                assert_eq!(v, vec![Some(1), Some(2), Some(3)]);
            }
            _ => panic!("Expected INT4 array"),
        }
    }

    #[test]
    fn parse_array_with_nulls() {
        let cell = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,NULL,3}").unwrap();
        match cell {
            Cell::Array(ArrayCell::I32(v)) => {
                assert_eq!(v, vec![Some(1), None, Some(3)]);
            }
            _ => panic!("Expected INT4 array"),
        }
    }

    #[test]
    fn parse_array_quoted_strings() {
        let cell = parse_cell_from_postgres_text(
            &Type::TEXT_ARRAY,
            r#"{"hello","world with spaces","with\"quotes"}"#,
        )
        .unwrap();
        match cell {
            Cell::Array(ArrayCell::String(v)) => {
                assert_eq!(
                    v,
                    vec![
                        Some("hello".to_owned()),
                        Some("world with spaces".to_owned()),
                        Some("with\"quotes".to_owned())
                    ]
                );
            }
            _ => panic!("Expected TEXT array"),
        }
    }

    #[test]
    fn parse_money_array_preserves_text_values() {
        let cell =
            parse_cell_from_postgres_text(&Type::MONEY_ARRAY, r#"{"$1,234.56",NULL,"-$0.01"}"#)
                .unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![
                Some("$1,234.56".to_owned()),
                None,
                Some("-$0.01".to_owned()),
            ]))
        );
    }

    #[test]
    fn unsupported_builtin_arrays_preserve_array_shape_as_strings() {
        let cell = parse_cell_from_postgres_text(&Type::INTERVAL, "1 day 02:03:04").unwrap();
        assert_eq!(cell, Cell::String("1 day 02:03:04".to_owned()));

        let cell =
            parse_cell_from_postgres_text(&Type::INTERVAL_ARRAY, r#"{"1 day",NULL,"2 hours"}"#)
                .unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![
                Some("1 day".to_owned()),
                None,
                Some("2 hours".to_owned()),
            ]))
        );

        let cell =
            parse_cell_from_postgres_text(&Type::INET_ARRAY, r#"{127.0.0.1,NULL,192.168.0.1}"#)
                .unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![
                Some("127.0.0.1".to_owned()),
                None,
                Some("192.168.0.1".to_owned()),
            ]))
        );
    }

    #[test]
    fn parse_box_array_splits_on_semicolon_delimiter() {
        let cell =
            parse_cell_from_postgres_text(&Type::BOX_ARRAY, "{(1,1),(0,0);NULL;(3,3),(2,2)}")
                .unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![
                Some("(1,1),(0,0)".to_owned()),
                None,
                Some("(3,3),(2,2)".to_owned()),
            ]))
        );
    }

    #[test]
    fn parse_array_mixes_borrowed_and_decoded_elements() {
        let cell =
            parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{plain,a\,b,"c,d",é,"",NULL}"#)
                .unwrap();
        assert_eq!(
            cell,
            Cell::Array(ArrayCell::String(vec![
                Some("plain".to_owned()),
                Some("a,b".to_owned()),
                Some("c,d".to_owned()),
                Some("é".to_owned()),
                Some(String::new()),
                None,
            ]))
        );
    }

    #[test]
    fn parse_array_empty() {
        let cell = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{}").unwrap();
        match cell {
            Cell::Array(ArrayCell::I32(v)) => {
                assert!(v.is_empty());
            }
            _ => panic!("Expected empty INT4 array"),
        }
    }

    #[test]
    fn parse_array_single_element() {
        let cell = parse_cell_from_postgres_text(&Type::BOOL_ARRAY, "{t}").unwrap();
        match cell {
            Cell::Array(ArrayCell::Bool(v)) => {
                assert_eq!(v, vec![Some(true)]);
            }
            _ => panic!("Expected BOOL array"),
        }
    }

    #[test]
    fn parse_array_invalid_format() {
        // Missing opening brace
        assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "1,2,3}").is_err());

        // Missing closing brace
        assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,2,3").is_err());

        // Too short
        assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{").is_err());
        assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "}").is_err());
        assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "").is_err());

        // Unterminated quote or escape.
        assert!(parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{"unterminated}"#).is_err());
        assert!(parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{dangling\}"#).is_err());
    }

    #[test]
    fn parse_array_escape_sequences() {
        // The array parser doesn't process escape sequences in the same way as
        // the table row parser It expects literal characters in the array
        // string
        let cell =
            parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{"line1\\nline2","tab\\there"}"#)
                .unwrap();
        match cell {
            Cell::Array(ArrayCell::String(v)) => {
                // These should be literal strings since array parser doesn't
                // decode escapes like table parser
                assert_eq!(
                    v,
                    vec![
                        Some("line1\\nline2".to_owned()),
                        Some("tab\\there".to_owned())
                    ]
                );
            }
            _ => panic!("Expected TEXT array with escape sequences"),
        }
    }

    #[test]
    fn parse_timestamptz_array_fallback() {
        let cell = parse_cell_from_postgres_text(
            &Type::TIMESTAMPTZ_ARRAY,
            "{\"2023-01-01 12:00:00.000+00\",\"2023-01-01 12:00:00.000+00:00:15\"}",
        )
        .unwrap();
        match cell {
            Cell::Array(ArrayCell::TimestampTz(v)) => {
                assert_eq!(v.len(), 2);
                assert!(v[0].is_some());
                assert!(v[1].is_some());
            }
            _ => panic!("Expected TIMESTAMPTZ array"),
        }
    }

    #[test]
    fn unknown_types_to_string() {
        // A built-in type without a dedicated cell keeps its text output.
        let custom_type = Type::MONEY;

        let cell = parse_cell_from_postgres_text(&custom_type, "test").unwrap();
        assert_eq!(cell, Cell::String("test".to_owned()));
    }
}
