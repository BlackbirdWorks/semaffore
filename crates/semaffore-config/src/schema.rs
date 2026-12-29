//! What the settings of a bootstrap file and of a flag set file are, so far as a finding may name a key.
//!
//! A key is told by its name only when it is written directly in a mapping whose keys are settings (a [`Node::Struct`])
//! or names the owner chooses (a [`Node::Map`]). Whatever stands anywhere else is the owner's data, a secret among it,
//! and no finding names it. A setting that is missing here loses only its name in a finding; `tests/schema.rs` holds
//! each struct of the table against the field list of the reader.

/// One step from a value of a document to one below it. A key is a key however it is spelled: `[0]` as a key is not
/// the first element of a list.
#[derive(Debug, Clone, Copy)]
pub enum Step<'a> {
    /// The value under this key of a mapping.
    Key(&'a str),
    /// An element of a list.
    Item,
}

/// One value of a document.
#[derive(Debug)]
pub enum Node {
    /// A scalar, a list of scalars or free data: no key below it is told.
    Value,
    /// A mapping of settings.
    Struct {
        /// The settings.
        fields: &'static [(&'static str, &'static Self)],
        /// Whether a key that no setting has is told. It is not where such a key can be a secret out of place (a
        /// secret reference, `auth`).
        open: bool,
        /// The setting that says which kind the mapping is: nothing else of it reads without it.
        tag: Option<&'static str>,
    },
    /// A mapping under names the owner chooses.
    Map(&'static Self),
    /// A list.
    List(&'static Self),
}

impl Node {
    /// The value one `step` below this one; `None` for a key that must not be told.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::schema::{BOOTSTRAP, Step};
    ///
    /// let connections = BOOTSTRAP.below(Step::Key("connections"));
    /// let password = connections.and_then(|it| it.below(Step::Key("mine"))?.below(Step::Key("password")));
    /// assert!(password.is_some_and(|it| it.below(Step::Key("[0]")).is_none()));
    /// ```
    #[must_use]
    pub fn below(&'static self, step: Step<'_>) -> Option<&'static Self> {
        let Step::Key(key) = step else {
            // an index holds no data, wherever it stands
            return match self {
                Self::List(item) => Some(item),
                Self::Value | Self::Struct { .. } | Self::Map(_) => Some(&VALUE),
            };
        };
        match self {
            // a merge key stands for the mapping it is written in
            Self::Struct { .. } if key == "<<" => Some(self),
            Self::Struct { fields, open, .. } => fields
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, node)| *node)
                .or_else(|| open.then_some(&VALUE)),
            Self::Map(value) => Some(value),
            Self::Value | Self::List(_) => None,
        }
    }

    /// Whether `key` of this mapping is a setting of it or a name the owner chooses, so that it may be told.
    ///
    /// ```
    /// assert!(semaffore_config::schema::BOOTSTRAP.knows("connections"));
    /// ```
    #[must_use]
    pub fn knows(&self, key: &str) -> bool {
        match self {
            Self::Struct { fields, .. } => {
                key == "<<" || fields.iter().any(|(name, _)| *name == key)
            }
            Self::Map(_) => true,
            Self::Value | Self::List(_) => false,
        }
    }

    /// How many of the `steps`, outermost first, may be told.
    #[must_use]
    pub fn told<'a>(&'static self, steps: impl IntoIterator<Item = Step<'a>>) -> usize {
        let mut at = self;
        steps
            .into_iter()
            .map_while(|step| at.below(step).map(|below| at = below))
            .count()
    }
}

const VALUE: Node = Node::Value;

const fn open(fields: &'static [(&'static str, &'static Node)]) -> Node {
    Node::Struct {
        fields,
        open: true,
        tag: None,
    }
}

/// A secret reference.
const SECRET: Node = Node::Struct {
    fields: &[
        ("fromEnv", &VALUE),
        ("fromEnvB64", &VALUE),
        ("fromFile", &VALUE),
    ],
    open: false,
    tag: None,
};

const DURATIONS: Node = open(&[("connect", &VALUE), ("request", &VALUE), ("io", &VALUE)]);

const CREDENTIALS: Node = open(&[
    ("type", &VALUE),
    ("roleArn", &VALUE),
    ("sessionName", &VALUE),
    ("externalId", &SECRET),
    ("tokenFile", &VALUE),
    ("stsEndpoint", &VALUE),
    ("accessKeyId", &SECRET),
    ("secretAccessKey", &SECRET),
    ("sessionToken", &SECRET),
]);

const CONNECTION: Node = Node::Struct {
    fields: &[
        ("type", &VALUE),
        ("maxRequestsPerSecond", &VALUE),
        ("path", &VALUE),
        ("startup", &VALUE),
        ("credentials", &CREDENTIALS),
        ("timeouts", &DURATIONS),
        (
            "retry",
            &open(&[
                ("maxAttempts", &VALUE),
                ("maxBackoff", &VALUE),
                ("attempts", &VALUE),
                ("backoff", &VALUE),
            ]),
        ),
        // free settings of the client library
        ("client", &VALUE),
        ("endpoint", &VALUE),
        ("region", &VALUE),
        ("caBundleFile", &VALUE),
        ("bucket", &VALUE),
        ("requestChecksumCalculation", &VALUE),
        ("responseChecksumValidation", &VALUE),
        ("pathStyle", &VALUE),
        (
            "tls",
            &open(&[
                ("serverName", &VALUE),
                ("caBundleFile", &VALUE),
                ("enable", &VALUE),
            ]),
        ),
        ("atomic", &VALUE),
        ("lookupTimeout", &VALUE),
        ("username", &VALUE),
        ("pipelining", &VALUE),
        ("keyPrefix", &VALUE),
        ("password", &SECRET),
        (
            "flagFiles",
            &Node::List(&open(&[("key", &VALUE), ("prefix", &VALUE)])),
        ),
        (
            "sentinel",
            &open(&[
                ("addresses", &VALUE),
                ("masterName", &VALUE),
                ("username", &VALUE),
                ("password", &SECRET),
            ]),
        ),
        ("addresses", &VALUE),
        ("db", &VALUE),
        ("blockingPipeline", &VALUE),
        ("forceSingleClient", &VALUE),
    ],
    open: true,
    tag: Some("type"),
};

const EXPORTER: Node = Node::Struct {
    fields: &[
        ("kind", &VALUE),
        ("connection", &VALUE),
        ("readConnection", &VALUE),
        ("meta", &Node::Map(&VALUE)),
        ("keyPrefix", &VALUE),
        ("eventType", &VALUE),
        ("flushInterval", &VALUE),
        ("maxEventInMemory", &VALUE),
        (
            "retry",
            &open(&[
                ("maxAttempts", &VALUE),
                ("initialBackoff", &VALUE),
                ("maxBackoff", &VALUE),
                ("maxElapsed", &VALUE),
                ("onExhausted", &VALUE),
            ]),
        ),
        ("maxBytes", &VALUE),
        ("blockTimeout", &VALUE),
        ("drainTimeout", &VALUE),
        ("overflowPolicy", &VALUE),
        ("hourlyRetention", &VALUE),
        ("dailyRetention", &VALUE),
        ("lastUsedRetention", &VALUE),
        ("hourlyBuckets", &VALUE),
        ("dailyBuckets", &VALUE),
        ("rollUp", &VALUE),
    ],
    open: true,
    tag: Some("kind"),
};

const ENTRIES: Node = Node::List(&open(&[
    ("connection", &VALUE),
    ("key", &VALUE),
    ("prefix", &VALUE),
]));

const SEGMENTS: Node = open(&[
    ("waitForStores", &VALUE),
    (
        "lru",
        &open(&[
            ("maxEntries", &VALUE),
            ("shards", &VALUE),
            ("ttl", &VALUE),
            ("negativeTtl", &VALUE),
        ]),
    ),
    (
        "resolver",
        &open(&[
            ("callTimeout", &VALUE),
            ("shutdownGrace", &VALUE),
            ("maxOverdue", &VALUE),
            ("maxIdBytes", &VALUE),
            (
                "default",
                &open(&[
                    (
                        "breaker",
                        &open(&[
                            ("enabled", &VALUE),
                            ("failures", &VALUE),
                            ("cooldown", &VALUE),
                        ]),
                    ),
                    ("concurrency", &open(&[("limit", &VALUE)])),
                    ("breakerCooldown", &VALUE),
                    ("breakerFailures", &VALUE),
                    ("noBreaker", &VALUE),
                    ("normalize", &VALUE),
                ]),
            ),
        ]),
    ),
]);

const LISTENER: Node = open(&[
    (
        "tls",
        &open(&[
            ("selfSigned", &open(&[("hosts", &VALUE)])),
            ("certFile", &VALUE),
            ("keyFile", &VALUE),
            ("minVersion", &VALUE),
            ("cert", &SECRET),
            ("key", &SECRET),
        ]),
    ),
    ("name", &VALUE),
    ("address", &VALUE),
    ("role", &VALUE),
    ("protocols", &VALUE),
    ("maxConnections", &VALUE),
]);

const SERVER: Node = open(&[
    (
        "inProcessEvaluation",
        &open(&[
            ("enabled", &VALUE),
            (
                "maxInlinedSegmentSize",
                &open(&[("ids", &VALUE), ("bytes", &VALUE)]),
            ),
            ("maxInlinedFlagBytes", &VALUE),
            ("maxInlinedFlagSetBytes", &VALUE),
        ]),
    ),
    (
        "streams",
        &open(&[
            (
                "sse",
                &open(&[
                    ("enabled", &VALUE),
                    ("publicUrl", &VALUE),
                    ("inactivityDelaySec", &VALUE),
                ]),
            ),
            ("websocket", &open(&[("enabled", &VALUE)])),
            ("maxConnections", &VALUE),
            ("maxConnectionsPerKey", &VALUE),
            ("maxAnonymousConnections", &VALUE),
            ("reconnectMin", &VALUE),
            ("reconnectMax", &VALUE),
            ("allowedOrigins", &VALUE),
        ]),
    ),
    ("ofrepEventStream", &VALUE),
    ("validateFlags", &VALUE),
    (
        "collector",
        &open(&[
            ("maxBodySize", &VALUE),
            ("maxEvents", &VALUE),
            ("maxInFlightSize", &VALUE),
        ]),
    ),
    ("unixSocketPath", &VALUE),
    ("unixSocketMode", &VALUE),
    ("listeners", &Node::List(&LISTENER)),
    (
        "shutdown",
        &open(&[("drainDelay", &VALUE), ("timeout", &VALUE)]),
    ),
    (
        "ops",
        &open(&[
            ("pprof", &open(&[("enabled", &VALUE)])),
            (
                "swagger",
                &open(&[("enabled", &VALUE), ("publicUrl", &VALUE)]),
            ),
        ]),
    ),
    ("evaluation", &open(&[("maxBodySize", &VALUE)])),
    ("configSync", &open(&[("minInterval", &VALUE)])),
    ("allowContextDateTime", &VALUE),
    ("versionHeader", &VALUE),
    ("hideBanner", &VALUE),
]);

const OBSERVABILITY: Node = open(&[
    ("logging", &open(&[("level", &VALUE), ("format", &VALUE)])),
    (
        "metrics",
        &open(&[
            ("enabled", &VALUE),
            ("legacyNames", &VALUE),
            ("perFlagLabels", &VALUE),
            ("perSegmentLabels", &VALUE),
            ("maxSegmentLabels", &VALUE),
        ]),
    ),
    (
        "tracing",
        &open(&[
            ("otlpEndpoint", &VALUE),
            ("serviceName", &VALUE),
            ("sampler", &VALUE),
            ("skipPaths", &VALUE),
            (
                "spanAttributes",
                &open(&[
                    ("requestHeaders", &VALUE),
                    ("flagMetadata", &VALUE),
                    ("refusedHeaders", &VALUE),
                ]),
            ),
            ("trustedCaller", &VALUE),
        ]),
    ),
]);

/// The bootstrap file.
pub const BOOTSTRAP: &Node = &open(&[
    ("connections", &Node::Map(&CONNECTION)),
    ("exporters", &Node::Map(&EXPORTER)),
    ("cacheDir", &VALUE),
    ("startTimeout", &VALUE),
    (
        "flags",
        &open(&[
            ("sources", &ENTRIES),
            ("segments", &ENTRIES),
            ("apiKeys", &VALUE),
        ]),
    ),
    (
        "flagSets",
        &open(&[
            ("pollInterval", &VALUE),
            ("jitter", &VALUE),
            ("maxObjects", &VALUE),
            ("eventAccelerator", &VALUE),
            ("sources", &ENTRIES),
        ]),
    ),
    ("segments", &SEGMENTS),
    ("server", &SERVER),
    ("observability", &OBSERVABILITY),
    (
        "evaluation",
        &open(&[
            ("contextEnrichment", &Node::Map(&VALUE)),
            ("environment", &VALUE),
            ("disableSemaphoreMetadata", &VALUE),
        ]),
    ),
    (
        "auth",
        &Node::Struct {
            fields: &[("adminKeys", &Node::List(&SECRET))],
            open: false,
            tag: None,
        },
    ),
    ("notifiers", &VALUE),
    ("version", &VALUE),
]);

/// A flag set file.
pub const SET_FILE: &Node = &open(&[
    ("name", &VALUE),
    ("apiKeys", &VALUE),
    ("public", &VALUE),
    ("flags", &ENTRIES),
    ("segments", &ENTRIES),
]);

/// The `kind: FlagSet` document.
pub const FLAG_SET_DOCUMENT: &Node = &open(&[
    ("apiVersion", &VALUE),
    ("kind", &VALUE),
    (
        "flagSets",
        &Node::List(&open(&[
            ("name", &VALUE),
            ("sources", &VALUE),
            ("segmentSources", &VALUE),
            ("apiKeys", &VALUE),
        ])),
    ),
]);

const RULE: Node = open(&[
    ("name", &VALUE),
    ("query", &VALUE),
    ("variation", &VALUE),
    ("percentage", &Node::Map(&VALUE)),
    (
        "progressiveRollout",
        &open(&[("initial", &ROLLOUT_STEP), ("end", &ROLLOUT_STEP)]),
    ),
    ("disable", &VALUE),
    ("onError", &VALUE),
]);

const ROLLOUT_STEP: Node = open(&[
    ("variation", &VALUE),
    ("percentage", &VALUE),
    ("date", &VALUE),
]);

/// The settings of a flag; a scheduled step writes them too, with a `date`.
macro_rules! flag {
    ($($more:expr),*) => {
        open(&[
            ("variations", &Node::Map(&VALUE)),
            ("targeting", &Node::List(&RULE)),
            ("bucketingKey", &VALUE),
            ("defaultRule", &RULE),
            ("experimentation", &open(&[("start", &VALUE), ("end", &VALUE)])),
            ("trackEvents", &VALUE),
            ("disable", &VALUE),
            ("version", &VALUE),
            ("metadata", &Node::Map(&VALUE)),
            ("converter", &VALUE),
            (
                "spanAttributes",
                &open(&[("requestHeaders", &VALUE), ("flagMetadata", &VALUE)]),
            ),
            $($more),*
        ])
    };
}

/// A flag file: flags under their names. A member id, a variation value or a metadata value can be a key below one of
/// its settings, and is not told.
pub const FLAG_FILE: &Node = &Node::Map(&flag!((
    "scheduledRollout",
    &Node::List(&flag!(("date", &VALUE)))
)));

/// A segments file.
pub const SEGMENTS_FILE: &Node = &open(&[
    ("apiVersion", &VALUE),
    ("kind", &VALUE),
    (
        "segments",
        &Node::List(&open(&[
            ("name", &VALUE),
            ("connection", &VALUE),
            ("members", &VALUE),
            ("mode", &VALUE),
            ("key", &VALUE),
            ("layout", &VALUE),
            ("missingKey", &VALUE),
            ("onError", &VALUE),
            (
                "version",
                &open(&[("value", &VALUE), ("key", &VALUE), ("interval", &VALUE)]),
            ),
            (
                "lru",
                &open(&[
                    ("maxEntries", &VALUE),
                    ("shards", &VALUE),
                    ("ttl", &VALUE),
                    ("negativeTtl", &VALUE),
                    ("enabled", &VALUE),
                    ("hold", &VALUE),
                ]),
            ),
            (
                "breaker",
                &open(&[
                    ("enabled", &VALUE),
                    ("failures", &VALUE),
                    ("cooldown", &VALUE),
                ]),
            ),
        ])),
    ),
]);
