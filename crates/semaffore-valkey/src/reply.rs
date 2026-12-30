//! The decoders of the server's replies: a page of `SSCAN`, the metadata hash, a version key, `CLUSTER SLOTS` and the
//! answers of the lookup commands. A refused reply fills nothing.
//!
//! They are public so that the fuzz targets reach them with any reply tree.

use std::collections::HashSet;

use semaffore_core::{Command, MetaFault, MetaRead, Reply, SdkMeta, StoreError, WriterHints};

use crate::ServerReply;
use crate::{ValkeyValue, reply_error};

/// Most pages of one scan: a store that keeps answering pages fails the scan (semaphore `MaxScanPages`).
pub const MAX_SCAN_PAGES: usize = 1 << 20;
/// The fields a reader asks of the metadata hash, in the order [`decode_meta`] reads them (semaphore
/// `redisproto.MetaReadFields`).
pub const META_FIELDS: [&str; 10] = [
    "version",
    "updatedAt",
    "members",
    "layout",
    "mode",
    "pending",
    "format",
    "normalize",
    "maxIdBytes",
    "writer",
];
/// The one metadata format that is read (semaphore `segment.MetaFormat`); a hash without the field has it.
const META_FORMAT: &str = "1";
/// What the version key value is prefixed with, so it never equals the token of an absent key.
const VERSION_PREFIX: &str = "v:";
/// The prefix of the token of a version value that is not UTF-8, so it equals no token of a value that is.
const BYTES_PREFIX: &str = "b:";

/// One `SSCAN` in progress: the cursor to send and the members read so far (semaphore `scanSet`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Scan {
    cursor: u64,
    pages: usize,
    // a set, not the last one alone: a loop may be longer than one page
    returned: HashSet<u64>,
    // a member that is not kept still shows that the set is there
    seen: bool,
    members: HashSet<String>,
}

/// What a page left of a [`Scan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// There are more pages: send [`Scan::cursor`].
    More(Scan),
    /// The scan is over: the members, `None` for a set that does not exist.
    Done(Option<HashSet<String>>),
}

impl Scan {
    /// The cursor the next `SSCAN` sends.
    #[must_use]
    pub const fn cursor(&self) -> u64 {
        self.cursor
    }

    /// Reads one reply of `SSCAN` as semaphore's `scanPage` does: a cursor that is a string of digits, and a list of
    /// strings. A member is its bytes there, and an id here is always UTF-8, so a member that is not can match none
    /// and is left out.
    ///
    /// The scan is taken by value, so a refused page leaves nothing behind.
    ///
    /// # Errors
    /// [`StoreError::Protocol`] for a reply of another shape or a scan of more than [`MAX_SCAN_PAGES`] pages, and
    /// [`StoreError::CursorLoop`] for a cursor that the scan has returned before.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_valkey::ValkeyValue;
    /// use semaffore_valkey::{Scan, Step};
    ///
    /// let page = ValkeyValue::Array(vec![
    ///     ValkeyValue::SimpleString("0".to_owned()),
    ///     ValkeyValue::Array(Vec::new()),
    /// ]);
    /// assert_eq!(Scan::default().page(page), Ok(Step::Done(None)));
    /// ```
    pub fn page(mut self, reply: ValkeyValue) -> Result<Step, StoreError> {
        let ValkeyValue::Array(parts) = reply else {
            return Err(StoreError::Protocol);
        };
        let Ok([cursor, items]) = <[ValkeyValue; 2]>::try_from(parts) else {
            return Err(StoreError::Protocol);
        };
        let next = cursor_of(&cursor).ok_or(StoreError::Protocol)?;
        let (ValkeyValue::Array(items) | ValkeyValue::Set(items)) = items else {
            return Err(StoreError::Protocol);
        };
        for item in items {
            self.seen = true;
            match item {
                ValkeyValue::BulkString(bytes) => {
                    self.members.extend(String::from_utf8(bytes.to_vec()).ok());
                }
                ValkeyValue::SimpleString(text) | ValkeyValue::VerbatimString { text, .. } => {
                    self.members.insert(text);
                }
                ValkeyValue::Okay => {
                    self.members.insert("OK".to_owned());
                }
                _ => return Err(StoreError::Protocol),
            }
        }
        if next == 0 {
            // a set that exists is never empty in the store: nothing read means no such key
            return Ok(Step::Done(self.seen.then_some(self.members)));
        }
        self.pages = self.pages.saturating_add(1);
        if !self.returned.insert(next) {
            return Err(StoreError::CursorLoop);
        }
        if self.pages >= MAX_SCAN_PAGES {
            return Err(StoreError::Protocol);
        }
        self.cursor = next;
        Ok(Step::More(self))
    }
}

/// The cursor of a page as Go's `strconv.ParseUint` reads it: digits alone, so no sign.
fn cursor_of(value: &ValkeyValue) -> Option<u64> {
    let digits = match value {
        ValkeyValue::BulkString(bytes) => std::str::from_utf8(bytes).ok()?,
        ValkeyValue::SimpleString(text) | ValkeyValue::VerbatimString { text, .. } => text,
        _ => return None,
    };
    // `u64::from_str` also takes a leading `+`
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The replies of the commands of a call (semaphore `decodeAll`).
///
/// An error reply or a failed group fails its own commands only; a reply of a shape its command does not return (not
/// an integer, not a list of the commands' length, a count that is not 0 or 1) means the stream cannot be trusted, so
/// the whole call fails.
///
/// # Errors
/// [`StoreError::Protocol`] for the whole call.
///
/// # Examples
///
/// ```
/// use semaffore_core::{Command, Reply};
/// use semaffore_valkey::ValkeyValue;
/// use semaffore_valkey::decode_replies;
///
/// let commands = [Command::Exists { key: "k".to_owned() }];
/// let got = decode_replies(&commands, vec![Ok(ValkeyValue::Int(1))]);
/// assert_eq!(got, Ok(vec![Ok(Reply::Exists(true))]));
/// ```
pub fn decode_replies(
    commands: &[Command],
    values: Vec<Result<ValkeyValue, StoreError>>,
) -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
    if values.len() != commands.len() {
        return Err(StoreError::Protocol);
    }
    commands
        .iter()
        .zip(values)
        .map(|(command, value)| match value {
            Err(err) => Ok(Err(err)),
            Ok(ValkeyValue::ServerError(err)) => Ok(Err(reply_error(err.err_code()))),
            Ok(value) => reply_of(command, value).map(Ok).ok_or(StoreError::Protocol),
        })
        .collect()
}

/// One reply by the shape of its command, `None` for a shape it never has.
fn reply_of(command: &Command, value: ValkeyValue) -> Option<Reply> {
    let flag = |item: &ValkeyValue| match item {
        // GLIDE hands the 0 and 1 of `SMISMEMBER` over as booleans, and any other integer as an integer
        ValkeyValue::Int(0) | ValkeyValue::Boolean(false) => Some(false),
        ValkeyValue::Int(1) | ValkeyValue::Boolean(true) => Some(true),
        _ => None,
    };
    match (command, value) {
        (Command::Exists { .. }, value) => flag(&value).map(Reply::Exists),
        (Command::Members { ids, .. }, ValkeyValue::Array(items) | ValkeyValue::Set(items))
            if items.len() == ids.len() =>
        {
            items
                .iter()
                .map(flag)
                .collect::<Option<Vec<_>>>()
                .map(Reply::Flags)
        }
        (Command::Members { .. }, _) => None,
    }
}

/// The token of the value of a version key: two values have one token only when their bytes are the same, as
/// semaphore compares them.
fn version_token(bytes: &[u8]) -> String {
    std::str::from_utf8(bytes).map_or_else(
        // `escape_ascii` escapes the backslash too, so no two values are written alike
        |_| format!("{BYTES_PREFIX}{}", bytes.escape_ascii()),
        |text| format!("{VERSION_PREFIX}{text}"),
    )
}

/// One `GET` reply of a version key: the token of the value, `None` for a key that does not exist.
///
/// # Errors
/// [`StoreError::Unavailable`] for an error reply and [`StoreError::Protocol`] for a reply that is no string.
///
/// # Examples
///
/// ```
/// use semaffore_valkey::ValkeyValue;
/// use semaffore_valkey::decode_version;
///
/// assert_eq!(decode_version(&ValkeyValue::Nil), Ok(None));
/// ```
pub fn decode_version(value: &ValkeyValue) -> Result<Option<String>, StoreError> {
    match value {
        ValkeyValue::BulkString(bytes) => Ok(Some(version_token(bytes))),
        ValkeyValue::Nil => Ok(None),
        ValkeyValue::ServerError(_) => Err(StoreError::Unavailable),
        _ => Err(StoreError::Protocol),
    }
}

/// A number hint as semaphore takes it (`parseNonNegativeCanonical`): digits alone, no sign and no leading zero.
fn hint_number(text: &str) -> Option<i64> {
    let canonical =
        (text == "0" || !text.starts_with('0')) && text.bytes().all(|byte| byte.is_ascii_digit());
    canonical.then(|| text.parse().ok()).flatten()
}

/// The number of a format that is not read, when it is written as a positive decimal number with no leading zero: the
/// stored text itself is never told (semaphore `parseFormat`).
fn format_number(text: &str) -> Option<u64> {
    let canonical = !text.starts_with('0') && text.bytes().all(|byte| byte.is_ascii_digit());
    canonical.then(|| text.parse().ok()).flatten()
}

/// The shape that Go's `time.Parse(time.RFC3339Nano, ...)` accepts and `jiff` takes more than: `T` between date and
/// time, colons in the time, no second 60 (`jiff` reads it as 59), and `Z` or `+hh:mm`.
fn is_rfc3339(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.get(10) != Some(&b'T')
        || bytes.get(13) != Some(&b':')
        || bytes.get(16) != Some(&b':')
        || bytes.get(17..19) == Some(b"60".as_slice())
    {
        return false;
    }
    if text.ends_with('Z') {
        return true;
    }
    text.len()
        .checked_sub(6)
        .and_then(|at| text.get(at..))
        .is_some_and(|tail| tail.starts_with(['+', '-']) && tail.as_bytes().get(3) == Some(&b':'))
}

/// One `HMGET` reply of [`META_FIELDS`] as the metadata it holds (semaphore `redisproto.DecodeMetaReply`).
///
/// `format` is looked at first: any value but `1` is unsupported, whatever else the hash has or lacks. None of the fields
/// is absent; only the pending mark is a segment written for the first time; the version, the time,
/// the layout and the mode must all be there and well formed (the count of members is optional), or the hash is bad.
///
/// # Examples
///
/// ```
/// use semaffore_core::MetaRead;
/// use semaffore_valkey::ValkeyValue;
/// use semaffore_valkey::{META_FIELDS, decode_meta};
///
/// let reply = ValkeyValue::Array(vec![ValkeyValue::Nil; META_FIELDS.len()]);
/// assert_eq!(decode_meta(&reply), MetaRead::Absent);
/// ```
#[must_use]
pub fn decode_meta(value: &ValkeyValue) -> MetaRead {
    let items = match value {
        ValkeyValue::ServerError(err) => {
            return match ServerReply::of(err.err_code(), err.details()) {
                ServerReply::WrongType => MetaRead::Bad(MetaFault::NotAHash),
                ServerReply::Denied => MetaRead::Denied,
                ServerReply::Other => MetaRead::Failed,
            };
        }
        ValkeyValue::Array(items) if items.len() == META_FIELDS.len() => items,
        _ => return MetaRead::Bad(MetaFault::NotAHash),
    };
    let mut fields: Vec<Option<String>> = Vec::with_capacity(items.len());
    for item in items {
        match item {
            ValkeyValue::Nil => fields.push(None),
            ValkeyValue::BulkString(bytes) => {
                fields.push(Some(String::from_utf8_lossy(bytes).into_owned()));
            }
            _ => return MetaRead::Bad(MetaFault::NotAHash),
        }
    }
    let [
        version,
        updated,
        members,
        layout,
        mode,
        pending,
        format,
        normalize,
        max_id_bytes,
        writer,
    ] = fields.as_slice()
    else {
        return MetaRead::Bad(MetaFault::NotAHash);
    };
    if let Some(format) = format.as_deref().filter(|format| *format != META_FORMAT) {
        return MetaRead::Unsupported(format_number(format), pending.is_some());
    }
    let pending = pending.is_some();
    // the writer's hints count: a hash that has one of them alone is not an absent one, it is malformed
    if [
        version,
        updated,
        members,
        layout,
        mode,
        format,
        normalize,
        max_id_bytes,
        writer,
    ]
    .iter()
    .all(|field| field.is_none())
    {
        return if pending {
            MetaRead::Found(SdkMeta {
                version: None,
                updated_at: None,
                members: None,
                pending,
                writer: WriterHints::default(),
            })
        } else {
            MetaRead::Absent
        };
    }
    let (Some(version), Some(updated), Some(_), Some(_)) = (version, updated, layout, mode) else {
        return MetaRead::Bad(missing([version, updated, layout, mode]));
    };
    match numbers(version, updated, members.as_deref()) {
        Ok((version, updated, members)) => found(
            version,
            updated,
            members,
            pending,
            [format, layout, mode, normalize, max_id_bytes],
        ),
        Err(field) => MetaRead::Bad(MetaFault::Unreadable(field)),
    }
}

/// The required fields that a hash lacks, in the order they are told.
fn missing(required: [&Option<String>; 4]) -> MetaFault {
    let names = ["version", "updatedAt", "layout", "mode"];
    MetaFault::Missing(
        names
            .into_iter()
            .zip(required)
            .filter_map(|(name, value)| value.is_none().then_some(name))
            .collect(),
    )
}

/// The version, the time and the member count, or the name of the first field that cannot be read.
fn numbers(
    version: &str,
    updated: &str,
    members: Option<&str>,
) -> Result<(i64, jiff::Timestamp, Option<i64>), &'static str> {
    let version = version.parse::<i64>().map_err(|_| "version")?;
    let updated = is_rfc3339(updated)
        .then(|| updated.parse::<jiff::Timestamp>().ok())
        .flatten()
        .ok_or("updatedAt")?;
    let members = members
        .map(|text| text.parse::<i64>().map_err(|_| "members"))
        .transpose()?;
    Ok((version, updated, members))
}

fn found(
    version: i64,
    updated: jiff::Timestamp,
    members: Option<i64>,
    pending: bool,
    hinted: [&Option<String>; 5],
) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some(updated.to_string()),
        members,
        pending,
        writer: hints(hinted),
    })
}

/// The hints of the writer: an empty one says nothing.
fn hints(fields: [&Option<String>; 5]) -> WriterHints {
    let [format, layout, mode, normalize, max_id_bytes] =
        fields.map(|field| field.clone().filter(|text| !text.is_empty()));
    WriterHints {
        format,
        layout,
        mode,
        normalize,
        max_id_bytes: max_id_bytes.and_then(|text| hint_number(&text)),
    }
}

/// The slot ranges of a `CLUSTER SLOTS` reply and the address of the primary of each. A range that cannot be read is
/// left out, and a reply that is no list has none.
///
/// # Examples
///
/// ```
/// use semaffore_valkey::ValkeyValue;
/// use semaffore_valkey::slot_ranges;
///
/// assert_eq!(slot_ranges(&ValkeyValue::Okay), Vec::new());
/// ```
#[must_use]
pub fn slot_ranges(reply: &ValkeyValue) -> Vec<(u16, u16, (String, u16))> {
    let ValkeyValue::Array(entries) = reply else {
        return Vec::new();
    };
    entries.iter().filter_map(range).collect()
}

fn range(entry: &ValkeyValue) -> Option<(u16, u16, (String, u16))> {
    let ValkeyValue::Array(fields) = entry else {
        return None;
    };
    let [
        ValkeyValue::Int(low),
        ValkeyValue::Int(high),
        ValkeyValue::Array(primary),
        ..,
    ] = fields.as_slice()
    else {
        return None;
    };
    let [ValkeyValue::BulkString(host), ValkeyValue::Int(port), ..] = primary.as_slice() else {
        return None;
    };
    let host = std::str::from_utf8(host).ok()?;
    // a node that does not know its own address has no client of its own: the cluster client serves its slots
    if host.is_empty() || host == "?" {
        return None;
    }
    Some((
        u16::try_from(*low).ok()?,
        u16::try_from(*high).ok()?,
        (host.to_owned(), u16::try_from(*port).ok()?),
    ))
}
