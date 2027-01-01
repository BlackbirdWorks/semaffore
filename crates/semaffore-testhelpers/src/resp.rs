//! The RESP protocol of a fake Valkey node.

/// The words of the first command of `text` and its length, `None` while it is not whole.
///
/// ```
/// let command = "*1\r\n$4\r\nPING\r\n";
/// let want = Some((vec!["PING".to_owned()], command.len()));
/// assert_eq!(semaffore_testhelpers::resp_command(command), want);
/// assert_eq!(semaffore_testhelpers::resp_command("*1\r\n$4\r\n"), None);
/// ```
#[must_use]
pub fn resp_command(text: &str) -> Option<(Vec<String>, usize)> {
    let mut lines = text
        .split_inclusive("\r\n")
        .map(|line| (line.strip_suffix("\r\n"), line.len()));
    let (header, mut used) = lines.next()?;
    let count: usize = header?.strip_prefix('*')?.parse().ok()?;
    let mut words = Vec::new();
    for _ in 0..count {
        let (size, size_len) = lines.next()?;
        size?;
        let (word, word_len) = lines.next()?;
        words.push(word?.to_owned());
        used = used.checked_add(size_len)?.checked_add(word_len)?;
    }
    Some((words, used))
}
