//! The binary reports the build version (the release tag, else the workspace version), the same one the server puts in its version header.

use std::process::Command;

use semaffore_http::server::Settings;

struct Row {
    name: &'static str,
    args: &'static [&'static str],
}

#[test]
fn version_flag_prints_the_workspace_version() {
    let rows = [
        Row {
            name: "long flag",
            args: &["--version"],
        },
        Row {
            name: "short flag",
            args: &["-v"],
        },
    ];
    let header_version = Settings::default().version;
    let number = header_version.strip_prefix('v').unwrap();
    for row in rows {
        let out = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .args(row.args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{}: exit status", row.name);
        let want = format!("semaffore {number}\n");
        assert_eq!(String::from_utf8(out.stdout).unwrap(), want, "{}", row.name);
        assert_eq!(
            number,
            option_env!("SEMAFFORE_VERSION").unwrap_or(env!("CARGO_PKG_VERSION")),
            "{}",
            row.name
        );
    }
}
