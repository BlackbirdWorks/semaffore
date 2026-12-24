//! Exporter entries that the start refuses, asked of the start and of `semaffore check`.

/// Exporter entries the start refuses, with a part of its message. Each follows [`EXPORTER_BASE`].
pub const EXPORTERS: [(&str, &str, &str); 2] = [
    (
        "both buckets off",
        "  a: {kind: valkey, connection: v, eventType: usage, hourlyBuckets: false, dailyBuckets: false}\n",
        "cannot both be false",
    ),
    (
        "a brace in the prefix",
        "  a: {kind: valkey, connection: v, eventType: usage, keyPrefix: \"a{b\"}\n",
        "keyPrefix",
    ),
];

/// The file up to its `exporters:` entries.
pub const EXPORTER_BASE: &str = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  fs: {type: file, path: .}\nflags: {sources: [{connection: fs, key: a.json}]}\nexporters:\n";
