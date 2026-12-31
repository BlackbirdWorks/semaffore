//! A row of the table: one SDK instance of a driver, on a flag set of its own.

use std::sync::Arc;

use semaffore_testhelpers::{test_timeout, wait_until};
use serde_json::{Value, json};

use crate::driver::{Client, Create, Details, Evaluate, Options, Type};
use crate::relay_process::Relay;
use crate::stack::{RelaySetup, SetFiles, Stack, stack, url_of};
use crate::{EVENT_WAIT_MS, POLL_MS, TICK};

/// A provider of a driver image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    JsWeb,
    JsServer,
    JsGoff,
    JsInProcess,
    GoOfrep,
    GoGoff,
    GoInProcess,
    PythonOfrep,
    JavaOfrep,
    JavaGoff,
    JavaInProcess,
    DotnetOfrep,
    DotnetGoff,
    DotnetInProcess,
    DotnetContrib,
}

impl Kind {
    /// The image and the kind name of the driver contract.
    pub(crate) const fn driver(self) -> (&'static str, &'static str) {
        match self {
            Self::JsWeb => ("js", "ofrep-web"),
            Self::JsServer => ("js", "ofrep-server"),
            Self::JsGoff => ("js", "goff"),
            Self::JsInProcess => ("js", "goff-inprocess"),
            Self::GoOfrep => ("go", "ofrep"),
            Self::GoGoff => ("go", "goff"),
            Self::GoInProcess => ("go", "goff-inprocess"),
            Self::PythonOfrep => ("python", "ofrep"),
            Self::JavaOfrep => ("java", "ofrep"),
            Self::JavaGoff => ("java", "goff"),
            Self::JavaInProcess => ("java", "goff-inprocess"),
            Self::DotnetOfrep => ("dotnet", "ofrep"),
            Self::DotnetGoff => ("dotnet", "goff"),
            Self::DotnetInProcess => ("dotnet", "goff-inprocess"),
            Self::DotnetContrib => ("dotnet", "goff-contrib"),
        }
    }

    pub(crate) const fn in_process(self) -> bool {
        matches!(
            self,
            Self::JsInProcess | Self::GoInProcess | Self::JavaInProcess | Self::DotnetInProcess
        )
    }

    /// Whether the SDK reads the flags on an interval of its own.
    pub(crate) const fn polls(self) -> bool {
        matches!(self, Self::JsWeb) || self.in_process()
    }

    /// The options of a row that evaluates and nothing else.
    pub(crate) fn options(self) -> Options {
        let data_collector = matches!(
            self,
            Self::JsGoff
                | Self::JsInProcess
                | Self::GoGoff
                | Self::GoInProcess
                | Self::JavaGoff
                | Self::JavaInProcess
                | Self::DotnetGoff
                | Self::DotnetInProcess
        );
        Options {
            cache: matches!(self, Self::JsWeb | Self::GoGoff).then_some("disabled"),
            disable_data_collection: data_collector.then_some(true),
            poll_interval_ms: None,
            stream: None,
        }
    }
}

/// A row: its flag set, and the instances of its SDK.
pub(crate) struct Row {
    pub(crate) stack: Arc<Stack>,
    /// The relay of the row, when it does not use the one of its stack.
    pub(crate) own: Option<Relay>,
    pub(crate) kind: Kind,
    /// Unique among the rows: the name of the instance and of the flag set.
    pub(crate) id: String,
    /// The key of the flag set.
    pub(crate) api_key: String,
    /// The instance.
    pub(crate) client: Client,
    driver: String,
}

impl Row {
    /// A row with no flag set and no instance yet, on the relay of its stack, or on one set up as `own`.
    pub(crate) async fn empty(kind: Kind, feature: &str, own: Option<RelaySetup>) -> Self {
        let (image, name) = kind.driver();
        let stack = stack(&[image]).await;
        let id = format!("{image}-{name}-{feature}").to_lowercase();
        let driver = stack.driver(image).await;
        let own = match own {
            Some(setup) => Some(stack.own_relay(&setup).await),
            None => None,
        };
        Self {
            client: Client::new(&driver, &id),
            api_key: format!("key-of-{id}-{}", std::process::id()),
            stack,
            own,
            kind,
            id,
            driver,
        }
    }

    /// A row whose flag set holds `flags`, with no instance created yet.
    pub(crate) async fn start(kind: Kind, feature: &str, flags: &str) -> Self {
        let row = Self::empty(kind, feature, None).await;
        row.publish_set(flags, None).await;
        row
    }

    /// The same on a relay of the row, its files under a prefix of their own.
    pub(crate) async fn alone(
        kind: Kind,
        feature: &str,
        flags: &str,
        mut setup: RelaySetup,
    ) -> Self {
        let (image, name) = kind.driver();
        setup.prefix = format!("{image}-{name}-{feature}/").to_lowercase();
        let row = Self::empty(kind, feature, Some(setup)).await;
        row.publish_set(flags, None).await;
        row
    }

    /// The relay of the row.
    pub(crate) fn relay(&self) -> &Relay {
        self.own.as_ref().unwrap_or_else(|| self.stack.relay())
    }

    /// Stop the relay of the row, do `meanwhile`, and start it again on the same ports and bootstrap file.
    pub(crate) async fn restart_relay(&mut self, meanwhile: &str) {
        let relay = self.own.as_mut().unwrap();
        relay.stop().await;
        let key = format!("{}/flags/{}.yaml", self.id, self.id);
        self.stack.put(&key, meanwhile).await;
        start_again(relay).await;
    }

    /// Where the files of the row are in the bucket.
    fn prefix(&self) -> String {
        if self.own.is_some() {
            format!("{}/", self.id)
        } else {
            String::new()
        }
    }

    /// Write the flag set of the row, once the relay serves it.
    pub(crate) async fn publish_set(&self, flags: &str, segments: Option<&str>) {
        let set = SetFiles {
            prefix: &self.prefix(),
            name: &self.id,
            keys: &[&self.api_key],
            flags,
            segments,
        };
        self.stack.publish_set(self.relay(), &set).await;
    }

    /// Change the flags of the set.
    pub(crate) async fn write_flags(&self, flags: &str) {
        let key = format!("{}flags/{}.yaml", self.prefix(), self.id);
        self.stack.put(&key, flags).await;
    }

    /// Another instance of the SDK of the row, `number` of it, with its own key.
    pub(crate) fn another(&self, number: usize, api_key: String) -> Self {
        Self {
            stack: Arc::clone(&self.stack),
            own: None,
            kind: self.kind,
            id: self.id.clone(),
            api_key,
            client: Client::new(&self.driver, &format!("{}-{number}", self.id)),
            driver: self.driver.clone(),
        }
    }

    /// The request that creates an instance of the row, with the static context a web SDK has.
    pub(crate) fn instance(&self, context: &Value) -> Create {
        Create {
            kind: self.kind.driver().1,
            relay_url: url_of(self.relay()),
            api_key: self.api_key.clone(),
            context: (self.kind == Kind::JsWeb).then(|| context.clone()),
            options: self.kind.options(),
        }
    }

    /// Create the instance of a row that follows the changes of its flags.
    pub(crate) async fn follow(&self) {
        let mut create = self.instance(&user());
        create.options.poll_interval_ms = self.kind.polls().then_some(POLL_MS);
        self.client.create(&create).await.unwrap();
    }

    /// The evaluation details of the instance for `context`, which a web SDK has already.
    pub(crate) async fn details(
        &self,
        flag: &str,
        kind: Type,
        default: Value,
        context: &Value,
    ) -> Details {
        self.client
            .evaluate(&Evaluate {
                flag_key: flag,
                kind,
                default,
                context: (self.kind != Kind::JsWeb).then_some(context),
            })
            .await
    }

    /// The value of `greeting` as the SDK answers it now.
    pub(crate) async fn greeting(&self, context: &Value) -> Value {
        self.details("greeting", Type::String, json!("the-default"), context)
            .await
            .value
    }

    /// Wait until the same instance answers `want`.
    pub(crate) async fn until_greeting(&self, want: &str) {
        let context = user();
        let seen = wait_until(TICK, async || self.greeting(&context).await == want).await;
        assert!(
            seen,
            "greeting never became {want}: {}",
            self.relay().log_of()
        );
    }

    /// How many requests the relay of the row answered with `status`.
    pub(crate) fn answered(&self, status: u16) -> usize {
        let line = format!(r#""status":{status}"#);
        self.relay().log_of().matches(&line).count()
    }

    /// Wait until the relay of the row has answered more than `before` requests with `status`.
    pub(crate) async fn until_answered(&self, status: u16, before: usize) {
        let seen = wait_until(TICK, async || self.answered(status) > before).await;
        assert!(seen, "no new {status}: {}", self.relay().log_of());
    }

    /// The value of the flag `still`, which no row changes.
    pub(crate) async fn still(&self) -> Value {
        self.details("still", Type::String, json!("the-default"), &user())
            .await
            .value
    }

    /// The flags named by every `configurationChanged` event after number `after`, one entry an event.
    pub(crate) async fn changes_after(&self, after: u64) -> Vec<Vec<String>> {
        let events = self.client.events(after, 0).await.events;
        events
            .into_iter()
            .filter(|event| event.kind == "configurationChanged")
            .map(|event| event.flags_changed)
            .collect()
    }

    /// Wait for a `configurationChanged` event after number `after`: its number.
    pub(crate) async fn changed_after(&self, mut after: u64) -> u64 {
        tokio::time::timeout(test_timeout(), async {
            loop {
                let next = self.client.events(after, EVENT_WAIT_MS).await;
                after = next.last;
                let change = next
                    .events
                    .into_iter()
                    .find(|event| event.kind == "configurationChanged");
                if let Some(change) = change {
                    break change.n;
                }
            }
        })
        .await
        .expect("no configurationChanged event")
    }
}

/// Start the stopped `relay` again, on its ports and bootstrap file, and wait until it is ready.
pub(crate) async fn start_again(relay: &mut Relay) {
    relay.child = Relay::spawn(relay.dir.path());
    let ready = relay.ready().await;
    assert!(ready, "relay not ready again: {}", relay.log_of());
}

/// The context of the rows that do not come from a scenario.
pub(crate) fn user() -> Value {
    json!({"targetingKey": "user-1", "plan": "free"})
}

/// [`greeting`] and a flag `still` that stays as it is.
pub(crate) fn greeting_and_still(default: &str) -> String {
    format!(
        "{}still:\n  variations: {{a: same}}\n  defaultRule: {{variation: a}}\n",
        greeting(default)
    )
}

/// A flag whose value the plan of the context picks, and by default is `default`.
pub(crate) fn greeting(default: &str) -> String {
    format!(
        "greeting:\n  variations: {{hello: hello, bye: bye, pro: pro}}\n  targeting:\n    \
         - {{name: pro-users, query: plan eq \"pro\", variation: pro}}\n  \
         defaultRule: {{variation: {default}}}\n"
    )
}

/// How the SDK shows a refused key: at the start when its provider calls the relay then, else on the first evaluation.
///
/// Source: observed from the SDKs, at the versions of `provider_tests/versions.json`.
pub(crate) const fn refusal_of(kind: Kind) -> &'static str {
    match kind {
        Kind::JsWeb | Kind::JsInProcess | Kind::JavaInProcess => "start PROVIDER_FATAL",
        Kind::GoInProcess | Kind::DotnetInProcess => "start GENERAL",
        Kind::DotnetOfrep | Kind::DotnetGoff => "evaluation PROVIDER_NOT_READY",
        Kind::JsServer
        | Kind::JsGoff
        | Kind::GoOfrep
        | Kind::GoGoff
        | Kind::PythonOfrep
        | Kind::JavaOfrep
        | Kind::JavaGoff
        | Kind::DotnetContrib => "evaluation GENERAL",
    }
}
