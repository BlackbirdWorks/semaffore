//! The two settings that turn every change stream off, after which nothing of them runs.

use std::sync::Arc;

use semaffore::streaming::{prepare, start};
use semaffore_core::state::Registry;
use semaffore_http::server::Settings;
use tokio::sync::watch;

#[tokio::test]
async fn with_sse_and_websocket_off_no_route_and_no_task_exists() {
    for (streams, tasks) in [
        ("{sse: false, websocket: false}", 0),
        ("{websocket: false}", 3),
        ("{sse: false}", 2),
        ("{}", 4),
    ] {
        let bootstrap = semaffore_testhelpers::bootstrap(&format!(
            "version: 2\nconnections:\n  f: {{type: file, path: /x}}\nflagSets:\n  sources: [{{connection: f, prefix: a/}}]\nserver:\n  listeners: [{{name: api, address: \":1031\"}}]\n  streams: {streams}\n"
        ))
        .expect("bootstrap");
        let mut settings = Settings::default();
        let clients = prepare(&bootstrap, &mut settings);
        assert_eq!(clients.is_some(), tasks > 0, "{streams}");
        assert_eq!(settings.streams.is_some(), tasks > 0, "{streams}");
        assert_eq!(
            settings.sse.is_some(),
            !streams.contains("sse: false"),
            "{streams}"
        );
        assert_eq!(
            settings.ws.is_some(),
            !streams.contains("websocket: false"),
            "{streams}"
        );
        let (_stop, stopped) = watch::channel(false);
        let started = start(clients, &Arc::new(Registry::new()), None, &stopped);
        assert_eq!(started.len(), tasks, "{streams}");
        started.iter().for_each(tokio::task::JoinHandle::abort);
    }
}
