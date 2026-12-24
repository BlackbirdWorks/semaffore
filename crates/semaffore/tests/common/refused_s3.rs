//! S3 settings that the start refuses, asked of the start and of `semaffore check`.

/// Retry modes of an S3 client that are not `standard` or `adaptive`.
pub const BAD_RETRY_MODES: [&str; 4] = ["bogus", "Standard", "3", "legacy"];

/// The bootstrap file that reads its flags from the S3 connection `s` with the settings `more`.
#[must_use]
pub fn s3_source(more: &str) -> String {
    format!(
        "version: 2\nconnections:\n  s: {{type: s3, region: us-east-1, bucket: b, {more}}}\nflags: {{sources: [{{connection: s, key: a.json}}]}}\n"
    )
}
