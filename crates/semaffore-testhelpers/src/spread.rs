/// About `rows` non-empty lines of `text`, spread over the whole of it by position.
///
/// Only the lines it returns are cut out: under Miri, cutting every line of a file of megabytes alone takes longer
/// than a job may run.
///
/// ```
/// assert_eq!(semaffore_testhelpers::spread_lines("a\nb\nc\nd\n", 2), ["a", "c"]);
/// ```
#[must_use]
pub fn spread_lines(text: &str, rows: usize) -> Vec<&str> {
    let gap = text.len().div_ceil(rows.max(1)).max(1);
    (0..text.len())
        .step_by(gap)
        .filter_map(|at| {
            let start = match at {
                0 => 0,
                _ => text
                    .as_bytes()
                    .iter()
                    .skip(at)
                    .position(|b| *b == b'\n')?
                    .checked_add(at)?
                    .checked_add(1)?,
            };
            text.get(start..)?
                .split('\n')
                .next()
                .filter(|line| !line.is_empty())
        })
        .collect()
}
