//! The data contract with the Go SDK, replayed from rows that semaphore's own code recorded
//! (`tools/golden/data_contract`): the keys and commands of a segment, what a metadata hash means, and the commands
//! that usage counts are written with. A recording server that speaks just enough RESP takes the place of the store,
//! so a row is compared with the words that reach the wire.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::Connection;
use semaffore_core::{
    CallBound, ConnStates, MetaFault, MetaRead, Normalize, SdkMeta, SegmentSetup, Segments, Store,
    SystemTicker, Trace, UsageRecord, UsageSink, default_key, meta_key, normalize_id,
};
use semaffore_valkey::{GlideOptions, ValkeyStore, ValkeyValue};
use semaffore_valkey::{Layout, Retention, ValkeyUsageSink};
use semaffore_valkey::{META_FIELDS, decode_meta};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// What the client library sends to set a connection up and to see that it lives: no part of the contract.
const CONNECTION_COMMANDS: &[&str] = &["HELLO", "CLIENT", "INFO", "PING", "SELECT"];

type Words = Vec<String>;

#[derive(Default)]
struct Recorded {
    commands: Vec<Words>,
    /// The metadata hash that `HMGET` reads.
    fields: BTreeMap<String, String>,
}

struct Recorder {
    port: u16,
    seen: Arc<Mutex<Recorded>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Recorder {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Recorded::default()));
        let shared = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, Arc::clone(&shared)));
            }
        });
        Self { port, seen, task }
    }

    /// The commands since the last call.
    fn take(&self) -> Vec<Words> {
        std::mem::take(&mut self.seen.lock().commands)
    }

    fn hold(&self, fields: BTreeMap<String, String>) {
        self.seen.lock().fields = fields;
    }

    /// A store on this server whose connection is made.
    async fn store(&self) -> Arc<ValkeyStore> {
        let yaml = format!(
            "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{}\"], lookupTimeout: 1m, timeouts: {{connect: 1m, io: 1m}}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n",
            self.port
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
            panic!("no valkey connection");
        };
        let store = ValkeyStore::connect_with("v", conn, &GlideOptions::default(), &|_| None)
            .await
            .unwrap();
        assert!(
            semaffore_testhelpers::wait_up(semaffore_testhelpers::test_timeout(), async || store
                .ping()
                .await)
            .await,
            "the recording server never answered"
        );
        Arc::new(store)
    }
}

/// One command, `None` at the end of the connection.
async fn command(reader: &mut BufReader<TcpStream>) -> Option<Words> {
    let mut line = String::new();
    reader.read_line(&mut line).await.ok()?;
    let count: usize = line.trim_end().strip_prefix('*')?.parse().ok()?;
    let mut words = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        reader.read_line(&mut line).await.ok()?;
        let len: usize = line.trim_end().strip_prefix('$')?.parse().ok()?;
        let mut word = vec![0; len.checked_add(2)?];
        reader.read_exact(&mut word).await.ok()?;
        word.truncate(len);
        words.push(String::from_utf8(word).ok()?);
    }
    Some(words)
}

fn bulk(text: &str) -> String {
    format!("${}\r\n{text}\r\n", text.len())
}

/// A well-formed reply of the kind the command gives.
fn reply(words: &[String], fields: &BTreeMap<String, String>) -> String {
    match words.first().map(String::as_str) {
        Some("HELLO") => format!(
            "%7\r\n{}{}{}{}{}:3\r\n{}:1\r\n{}{}{}{}{}*0\r\n",
            bulk("server"),
            bulk("valkey"),
            bulk("version"),
            bulk("9.0.0"),
            bulk("proto"),
            bulk("id"),
            bulk("mode"),
            bulk("standalone"),
            bulk("role"),
            bulk("master"),
            bulk("modules"),
        ),
        Some("INFO") => bulk("# Replication\r\nrole:master\r\n"),
        Some("PING") => "+PONG\r\n".to_owned(),
        Some("SMISMEMBER") => {
            let ids = words.len().saturating_sub(2);
            format!("*{ids}\r\n{}", ":0\r\n".repeat(ids))
        }
        Some("SSCAN") => format!("*2\r\n{}*1\r\n{}", bulk("0"), bulk("ada")),
        Some("HMGET") => {
            let asked = words.get(2..).unwrap_or_default();
            let values: String = asked
                .iter()
                .map(|name| {
                    fields
                        .get(name)
                        .map_or_else(|| "_\r\n".to_owned(), |value| bulk(value))
                })
                .collect();
            format!("*{}\r\n{values}", asked.len())
        }
        Some("EXISTS" | "HINCRBY" | "EXPIREAT" | "ZADD" | "ZREMRANGEBYSCORE" | "PERSIST") => {
            ":1\r\n".to_owned()
        }
        _ => "+OK\r\n".to_owned(),
    }
}

async fn serve(socket: TcpStream, seen: Arc<Mutex<Recorded>>) {
    let mut reader = BufReader::new(socket);
    let mut queued: Option<Vec<String>> = None;
    while let Some(mut words) = command(&mut reader).await {
        if let Some(name) = words.first_mut() {
            name.make_ascii_uppercase();
        }
        let answer = {
            let mut seen = seen.lock();
            let answer = reply(&words, &seen.fields);
            let name = words.first().map_or_default(String::as_str);
            let answer = match (name, &mut queued) {
                ("MULTI", _) => {
                    queued = Some(Vec::new());
                    answer
                }
                ("EXEC", _) => {
                    let items = queued.take().unwrap_or_default();
                    format!("*{}\r\n{}", items.len(), items.concat())
                }
                (_, Some(items)) => {
                    items.push(answer);
                    "+QUEUED\r\n".to_owned()
                }
                (_, None) => answer,
            };
            if !CONNECTION_COMMANDS.contains(&name) {
                seen.commands.push(words);
            }
            answer
        };
        if reader.get_mut().write_all(answer.as_bytes()).await.is_err() {
            return;
        }
    }
}

/// The rows after the first line, which names the semaphore version they came from.
fn rows<T: serde::de::DeserializeOwned>(file: &str) -> Vec<T> {
    let mut lines = file.lines();
    let source: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert!(
        source["semaphore"].is_string(),
        "the first line names semaphore"
    );
    lines
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SegmentRow {
    name: String,
    prefix: String,
    layout: semaffore_config::Layout,
    key: Option<String>,
    missing_key: Option<String>,
    ids: Vec<String>,
    member_key: String,
    meta_key: String,
    lookup: Vec<Words>,
    snapshot: Option<Vec<Words>>,
    metadata: Option<Vec<Words>>,
}

/// The segment of a row as a relay with this definition holds it.
fn segment(row: &SegmentRow, mode: &str, store: &Arc<ValkeyStore>) -> Segments {
    let mut definition = serde_json::json!({
        "name": row.name,
        "connection": "v",
        "mode": mode,
        "layout": match row.layout {
            semaffore_config::Layout::Set => "set",
            semaffore_config::Layout::Keys => "keys",
        },
    });
    if let Some(key) = &row.key {
        definition["key"] = Value::from(key.as_str());
    }
    if let Some(missing) = &row.missing_key {
        definition["missingKey"] = Value::from(missing.as_str());
    }
    let store: Arc<dyn Store> = Arc::<ValkeyStore>::clone(store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::from([("v".to_owned(), row.prefix.clone())]),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let body = format!("segments: [{definition}]\n");
    setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(&body))
            .unwrap()
            .segments,
    )
}

/// Go `redisproto.DefaultKey` and `MetaKey`, and the commands of `valkeysegment` for a lookup, a snapshot and the
/// metadata.
#[rstest]
#[case::segments(include_str!("../fixtures/golden/data_contract/segments.jsonl"))]
#[tokio::test]
async fn a_segment_is_read_with_the_keys_and_commands_of_semaphore(#[case] text: &str) {
    let rows: Vec<SegmentRow> = rows(text);
    assert!(rows.len() >= 14, "rows: {}", rows.len());
    let server = Recorder::start().await;
    let store = server.store().await;
    for (index, row) in rows.iter().enumerate() {
        let row_name = format!(
            "row {index}: {} {:?} {:?}",
            row.name, row.prefix, row.layout
        );
        if row.key.is_none() {
            assert_eq!(
                default_key(&row.prefix, &row.name, row.layout),
                row.member_key,
                "{row_name}"
            );
        }
        assert_eq!(meta_key(&row.prefix, &row.name), row.meta_key, "{row_name}");

        let wanted: Vec<(&str, &str)> = row
            .ids
            .iter()
            .map(|id| (row.name.as_str(), id.as_str()))
            .collect();
        let lookup = segment(row, "lookup", &store);
        server.take();
        lookup.prefetch_traced(&wanted, &Trace::off()).await;
        assert_eq!(server.take(), row.lookup, "{row_name}: lookup");

        // a row without both halves must not pass by leaving a check out
        match (row.layout, &row.snapshot, &row.metadata) {
            (semaffore_config::Layout::Set, Some(snapshot), Some(metadata)) => {
                let held = segment(row, "snapshot", &store);
                server.take();
                held.follow_meta().await;
                assert_eq!(&server.take(), metadata, "{row_name}: metadata");
                assert_eq!(held.refresh().await, 0, "{row_name}");
                assert_eq!(&server.take(), snapshot, "{row_name}: snapshot");
            }
            (semaffore_config::Layout::Keys, None, None) => {}
            (semaffore_config::Layout::Set | semaffore_config::Layout::Keys, ..) => {
                panic!("{row_name}: a set row has a snapshot and metadata, a keys row neither")
            }
        }
    }
}

/// Go `redisproto.DecodeMetaReply`: what the reader makes of a metadata hash.
#[rstest]
#[case::metadata(include_str!("../fixtures/golden/data_contract/metadata.jsonl"))]
#[tokio::test]
async fn a_metadata_hash_is_read_as_semaphore_reads_it(#[case] text: &str) {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "camelCase")]
    struct Meta {
        version: Option<i64>,
        updated_at: Option<String>,
        members: Option<i64>,
        pending: bool,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Row {
        name: String,
        fields: BTreeMap<String, String>,
        read: String,
        meta: Option<Meta>,
        format: Option<u64>,
    }
    let rows: Vec<Row> = rows(text);
    assert!(rows.len() >= 40, "rows: {}", rows.len());
    let server = Recorder::start().await;
    let store = server.store().await;
    let key = [meta_key("", "beta")];
    for row in rows {
        let want = match (row.read.as_str(), row.meta) {
            ("unsupported", None) => {
                MetaRead::Unsupported(row.format, row.fields.contains_key("pending"))
            }
            ("absent", None) => MetaRead::Absent,
            ("bad", None) => MetaRead::Bad(MetaFault::NotAHash),
            ("found", Some(meta)) => MetaRead::Found(SdkMeta {
                version: meta.version,
                updated_at: meta.updated_at,
                members: meta.members,
                pending: meta.pending,
                writer: semaffore_core::WriterHints::default(),
            }),
            (read, _) => panic!("{}: {read} is no answer of a reader", row.name),
        };
        server.hold(row.fields);
        let read = store.metadata(&key).await;
        let read = read.map(|all| all.into_iter().map(without_hints).collect::<Vec<_>>());
        assert_eq!(read, Ok(vec![want]), "{}", row.name);
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Tally {
    flag: String,
    count: i64,
    last_used: i64,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct UsageRow {
    name: String,
    prefix: String,
    flag_set: String,
    now: i64,
    hourly_seconds: u64,
    daily_seconds: u64,
    last_used_seconds: u64,
    records: Vec<Tally>,
    #[serde(default)]
    refused: bool,
    #[serde(default)]
    commands: Vec<Words>,
}

/// Go `valkeyexporter`: the retentions note and the transaction of the first flush of a connection.
#[rstest]
#[case::usage(include_str!("../fixtures/golden/data_contract/usage.jsonl"))]
#[tokio::test]
async fn usage_is_written_with_the_keys_and_commands_of_semaphore(#[case] text: &str) {
    let rows: Vec<UsageRow> = rows(text);
    assert!(rows.len() >= 17, "rows: {}", rows.len());
    let server = Recorder::start().await;
    for row in rows {
        let layout = Layout::new(&row.prefix);
        assert_eq!(layout.is_err(), row.refused, "{}: the prefix", row.name);
        let Ok(layout) = layout else {
            continue;
        };
        let store = Arc::into_inner(server.store().await).unwrap();
        let retention = Retention {
            hourly: Duration::from_secs(row.hourly_seconds),
            daily: Duration::from_secs(row.daily_seconds),
            last_used: Duration::from_secs(row.last_used_seconds),
        };
        let now = row.now;
        // the name that the generator writes in place of the random one of an exporter
        let sink =
            ValkeyUsageSink::new(store, layout, retention, Box::new(move || now), "INSTANCE");
        let records: Vec<UsageRecord> = row
            .records
            .into_iter()
            .map(|record| UsageRecord {
                flag_set: row.flag_set.clone(),
                flag: record.flag,
                count: record.count,
                last_used: record.last_used,
            })
            .collect();
        server.take();
        assert_eq!(sink.export(&records, 0).await, Ok(()), "{}", row.name);
        let mut seen = Vec::new();
        let all = async {
            while without_probe(&seen).len() < row.commands.len() {
                seen.extend(server.take());
                tokio::task::yield_now().await;
            }
        };
        semaffore_testhelpers::within_test_timeout(&row.name, all)
            .await
            .unwrap();
        let mut seen = without_probe(&seen);
        // the note is written beside the flush: its place among the commands is no part of the contract
        seen.sort_by_key(|words| !words.iter().any(|word| word.ends_with(":retention")));
        assert_eq!(seen, row.commands, "{}", row.name);
    }
}

/// Drops the empty `MULTI`/`EXEC` transaction probe pair before comparing recorded commands.
fn without_probe(sent: &[Words]) -> Vec<Words> {
    let mut out = Vec::with_capacity(sent.len());
    let mut index = 0;
    while index < sent.len() {
        let is_probe = sent
            .get(index)
            .and_then(|words| words.first())
            .map(String::as_str)
            == Some("MULTI")
            && sent
                .get(index.saturating_add(1))
                .and_then(|words| words.first())
                .map(String::as_str)
                == Some("EXEC");
        if is_probe {
            index = index.saturating_add(2);
            continue;
        }
        if let Some(words) = sent.get(index) {
            out.push(words.clone());
        }
        index = index.saturating_add(1);
    }
    out
}

/// semaphore's own contract vectors (`sdk/v1/segments/testdata/contract/v1/meta.jsonl`, copied from `960b05e8e`): the
/// Valkey rows of the metadata hash.
#[rstest]
#[case::meta(include_str!("../fixtures/golden/contract/v1/meta.jsonl"))]
fn semaphores_metadata_vectors_are_read_as_they_say(#[case] text: &str) {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Vector {
        name: String,
        store: String,
        #[serde(default)]
        hash: BTreeMap<String, String>,
        want: String,
        want_format_label: Option<String>,
        want_version: Option<i64>,
        want_updated_at: Option<String>,
        want_members: Option<i64>,
        #[serde(default)]
        want_pending: bool,
        want_max_id_bytes: Option<i64>,
    }
    let vectors: Vec<Vector> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut replayed = 0_usize;
    for vector in vectors.into_iter().filter(|v| v.store == "valkey") {
        let reply = ValkeyValue::Array(
            META_FIELDS
                .iter()
                .map(|field| {
                    vector.hash.get(*field).map_or(ValkeyValue::Nil, |value| {
                        ValkeyValue::BulkString(value.clone().into_bytes().into())
                    })
                })
                .collect(),
        );
        let want = match vector.want.as_str() {
            "absent" => MetaRead::Absent,
            "badMeta" => MetaRead::Bad(MetaFault::NotAHash),
            "unsupportedFormat" => MetaRead::Unsupported(
                vector
                    .want_format_label
                    .and_then(|label| label.parse().ok()),
                vector.want_pending,
            ),
            "ok" | "pendingOnly" => MetaRead::Found(SdkMeta {
                version: vector.want_version,
                updated_at: vector.want_updated_at,
                members: vector.want_members,
                pending: vector.want_pending,
                writer: semaffore_core::WriterHints::default(),
            }),
            other => panic!("{}: {other} is no answer of a reader", vector.name),
        };
        let read = decode_meta(&reply);
        if let MetaRead::Found(meta) = &read {
            let recorded = |name: &str| vector.hash.get(name).filter(|text| !text.is_empty());
            assert_eq!(meta.writer.layout.as_ref(), recorded("layout"));
            assert_eq!(meta.writer.mode.as_ref(), recorded("mode"));
            assert_eq!(meta.writer.normalize.as_ref(), recorded("normalize"));
            assert_eq!(meta.writer.format.as_ref(), recorded("format"));
            assert_eq!(
                meta.writer.max_id_bytes, vector.want_max_id_bytes,
                "{}",
                vector.name
            );
        }
        assert_eq!(without_hints(read), want, "{}", vector.name);
        replayed = replayed.saturating_add(1);
    }
    assert_eq!(replayed, 12);
}

/// The rows of the golden files and vectors record no writer hint, and not why a hash is bad.
fn without_hints(read: MetaRead) -> MetaRead {
    match read {
        MetaRead::Found(meta) => MetaRead::Found(SdkMeta {
            writer: semaffore_core::WriterHints::default(),
            ..meta
        }),
        MetaRead::Bad(_) => MetaRead::Bad(MetaFault::NotAHash),
        other => other,
    }
}

fn vectors<T: serde::de::DeserializeOwned>(text: &str) -> Vec<T> {
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// `keys.jsonl` of the same vectors: the member key of a definition with no key of its own, and its metadata key.
#[rstest]
#[case::keys(include_str!("../fixtures/golden/contract/v1/keys.jsonl"))]
fn semaphores_key_vectors_are_built_as_they_say(#[case] text: &str) {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Vector {
        name: String,
        prefix: String,
        segment: String,
        key: Option<String>,
        layout: String,
        want_member_key: String,
        want_meta_key: String,
    }
    let rows: Vec<Vector> = vectors(text);
    assert_eq!(rows.len(), 5);
    for row in rows {
        let layout = match row.layout.as_str() {
            "set" => semaffore_config::Layout::Set,
            "keys" => semaffore_config::Layout::Keys,
            other => panic!("{}: {other} is no layout", row.name),
        };
        let member = row
            .key
            .unwrap_or_else(|| default_key(&row.prefix, &row.segment, layout));
        assert_eq!(member, row.want_member_key, "{}", row.name);
        assert_eq!(
            meta_key(&row.prefix, &row.segment),
            row.want_meta_key,
            "{}",
            row.name
        );
    }
}

/// `usage.jsonl` of the same vectors: the keys of the usage store.
#[rstest]
#[case::usage(include_str!("../fixtures/golden/contract/v1/usage.jsonl"))]
fn semaphores_usage_key_vectors_are_built_as_they_say(#[case] text: &str) {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Vector {
        name: String,
        prefix: String,
        #[serde(default)]
        flag_set: String,
        at: Option<jiff::Timestamp>,
        #[serde(default)]
        instance: String,
        #[serde(default)]
        want_invalid_prefix: bool,
        #[serde(flatten)]
        want: BTreeMap<String, Value>,
    }
    let rows: Vec<Vector> = vectors(text);
    assert_eq!(rows.len(), 4);
    for row in rows {
        let layout = Layout::new(&row.prefix);
        assert_eq!(layout.is_err(), row.want_invalid_prefix, "{}", row.name);
        let (Ok(layout), Some(at)) = (layout, row.at) else {
            continue;
        };
        let keys = [
            ("wantHourKey", layout.hour_key(&row.flag_set, at)),
            ("wantDayKey", layout.day_key(&row.flag_set, at)),
            ("wantLastKey", layout.last_key(&row.flag_set)),
            (
                "wantMarkerKey",
                layout.marker_key(&row.flag_set, &row.instance),
            ),
            ("wantRetentionKey", layout.retention_key()),
        ];
        for (field, key) in keys {
            assert_eq!(row.want[field], Value::from(key), "{}: {field}", row.name);
        }
    }
}

/// `ids.jsonl` of the same vectors: the id as it is looked up. A request is JSON, so an id of semaffore is always UTF-8:
/// the rows of raw bytes that are not cannot be asked (semaphore keeps them under `none` and refuses them under
/// `trimLower`).
#[rstest]
#[case::ids(include_str!("../fixtures/golden/contract/v1/ids.jsonl"))]
fn semaphores_id_vectors_are_normalised_as_they_say(#[case] text: &str) {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Vector {
        name: String,
        normalize: String,
        max_id_bytes: usize,
        raw: Option<String>,
        raw_hex: Option<String>,
        want: String,
        want_key: Option<String>,
    }
    let rows: Vec<Vector> = vectors(text);
    assert_eq!(rows.len(), 19);
    let mut unaskable = 0_usize;
    for row in rows {
        let Some(raw) = row.raw else {
            let hex = row.raw_hex.unwrap();
            let bytes: Vec<u8> = hex
                .as_bytes()
                .chunks(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect();
            assert!(String::from_utf8(bytes).is_err(), "{}", row.name);
            unaskable = unaskable.saturating_add(1);
            continue;
        };
        let norm = match row.normalize.as_str() {
            "none" => Normalize::None,
            "trimLower" => Normalize::TrimLower,
            other => panic!("{}: {other} is no normalisation", row.name),
        };
        let got = normalize_id(norm, &raw, row.max_id_bytes);
        match row.want.as_str() {
            "ok" => assert_eq!(got.ok(), row.want_key, "{}", row.name),
            "empty" => assert_eq!(got.ok().as_deref(), Some(""), "{}", row.name),
            "tooLong" => assert!(got.is_err(), "{}", row.name),
            other => panic!("{}: {other} is no answer for an id of UTF-8", row.name),
        }
    }
    assert_eq!(unaskable, 2);
}
