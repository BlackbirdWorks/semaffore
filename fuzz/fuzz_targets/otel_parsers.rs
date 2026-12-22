#![no_main]

//! Fuzz target for `semaffore_otel` outside-input parsers and procfs CPU time parser.

use libfuzzer_sys::fuzz_target;
use semaffore_otel::{
    Variables, build_propagator, build_resource, export_timeout, parse_cpu_seconds, parse_headers,
    parse_resource_attributes, propagator_fields,
};

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    assert_eq!(parse_headers(text), parse_headers(text));
    assert_eq!(
        parse_resource_attributes(text),
        parse_resource_attributes(text)
    );
    let vars =
        Variables::read(|name| (name == "OTEL_RESOURCE_ATTRIBUTES").then(|| text.to_owned()));
    let _ = build_resource(None, "0.1.0", &vars);
    assert_eq!(propagator_fields(Some(text)), propagator_fields(Some(text)));
    let _ = build_propagator(Some(text));
    assert_eq!(
        export_timeout(Some(text), Some(text)),
        export_timeout(Some(text), Some(text))
    );
    assert!(parse_cpu_seconds(text, 0).is_none());
    let cpu = parse_cpu_seconds(text, 100);
    assert_eq!(cpu, parse_cpu_seconds(text, 100));
    if let Some((user, sys)) = cpu {
        assert!(user.is_finite() && user >= 0.0, "invalid user cpu: {user}");
        assert!(sys.is_finite() && sys >= 0.0, "invalid sys cpu: {sys}");
    }
});
