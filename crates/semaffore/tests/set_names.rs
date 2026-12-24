//! The name rule of a flag set (semaphore `flagspec.ValidName`): a file whose name breaks it is not served, so no set
//! can take the name of the merged public flag set.

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};

#[tokio::test]
async fn a_flag_set_file_with_a_bad_name_is_not_served() {
    struct Case {
        name: &'static str,
        file: &'static str,
        text: &'static str,
        want_served: bool,
    }
    let cases = [
        Case {
            name: "the reserved name",
            file: "a.yaml",
            text: "name: \"@public\"\nflags:\n  - key: f.yaml\n",
            want_served: false,
        },
        Case {
            name: "an upper case name",
            file: "a.yaml",
            text: "name: Alpha\npublic: true\nflags:\n  - key: f.yaml\n",
            want_served: false,
        },
        Case {
            name: "a file name that breaks the rule",
            file: "Bad_Name.yaml",
            text: "flags:\n  - key: f.yaml\n",
            want_served: false,
        },
        Case {
            name: "a good name in the file",
            file: "a.yaml",
            text: "name: alpha-1\npublic: true\nflags:\n  - key: f.yaml\n",
            want_served: true,
        },
        Case {
            name: "a good file name",
            file: "alpha.yaml",
            text: "public: true\nflags:\n  - key: f.yaml\n",
            want_served: true,
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sets")).unwrap();
        std::fs::write(dir.path().join("sets").join(case.file), case.text).unwrap();
        std::fs::write(
            dir.path().join("f.yaml"),
            "f:\n  variations: {a: 1, b: 0}\n  defaultRule: {name: d, variation: a}\n",
        )
        .unwrap();
        let port = semaffore_testhelpers::free_port();
        let yaml = format!(
            "version: 2\nconnections:\n  one: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: sets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
            dir.path().display()
        );
        let parts = from_bootstrap(&semaffore_testhelpers::bootstrap(&yaml).unwrap(), &|_| None)
            .await
            .unwrap();
        let registry = Arc::new(Registry::new());
        let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::new(Status::new()),
        ));
        loader.pass().await;
        let served = registry.load().sets().count() > 0;
        assert_eq!(served, case.want_served, "{}", case.name);
    }
}
