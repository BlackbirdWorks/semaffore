#![no_main]

//! Fuzz target for `semaffore_config::Bootstrap::from_yaml_with`: no panic, one answer, and no error or `Debug` that shows a
//! value it must not.

#[path = "../shared/marker.rs"]
mod marker;
#[path = "../shared/secrets.rs"]
mod secrets;

use libfuzzer_sys::fuzz_target;
use semaffore_config::{Bootstrap, Overrides};

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    // what `check` reads of a file the start refuses
    let _ = (
        semaffore_config::Bootstrap::read_faults(text),
        semaffore_config::Bootstrap::unknown_connections(text),
    );
    let first = Bootstrap::from_yaml_with(text, &Overrides::default());
    let second = Bootstrap::from_yaml_with(text, &Overrides::default());
    assert_eq!(first.is_ok(), second.is_ok());
    if let (Err(a), Err(b)) = (&first, &second) {
        assert_eq!(a.to_string(), b.to_string());
    }
    for marked in [marker::Marked::of(text), secrets::secret_setting(text)]
        .into_iter()
        .flatten()
    {
        let read = Bootstrap::from_yaml_with(&marked.text, &Overrides::default());
        marked.check(&read);
        // the reader writes no log; the relay logs the error and the names of the ignored keys
        if let Ok(read) = &read {
            let ignored: Vec<String> = read.ignored.iter().map(ToString::to_string).collect();
            secrets::check_told(&marked, &ignored.join(" "));
        }
    }
});
