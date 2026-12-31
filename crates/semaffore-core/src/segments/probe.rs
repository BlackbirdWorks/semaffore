//! What the start check of a connection asks of the store: the commands that the segments of the connection need (port
//! of semaphore `redisproto.ProbeKeys`, `SnapshotProbes` and `PlanProbes`). As semaphore does, the set of a snapshot
//! is probed as a lookup set too. Beyond semaphore, `SCARD` and `SSCAN` of a lookup set that is held in memory are
//! tried, and a refusal of them is only warned about.

use std::collections::{BTreeMap, HashSet};

use semaffore_config::{Layout, MissingKey};

/// The most namespaces that the check probes, the set and the keys layouts together (`MaxInitProbes`).
const MAX_INIT_PROBES: usize = 16;

/// The id that the probes look up (`ProbeID`).
pub const PROBE_ID: &str = "init-probe";

/// One segment of a connection, as the probes see it (`redisproto.SegmentOptions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeSegment {
    /// The name of the segment.
    pub name: String,
    /// The layout of its members.
    pub layout: Layout,
    /// The set key, or the prefix of the member keys.
    pub key: String,
    /// What a missing key means.
    pub missing: MissingKey,
    /// The segment is read as a snapshot.
    pub snapshot: bool,
    /// A lookup set that is held whole in memory when it fits: it is counted (`SCARD`) and then scanned (`SSCAN`).
    pub hold: bool,
    /// The declared version key, if any.
    pub version_key: Option<String>,
    /// The key of the metadata of the segment writer, when the segment follows it.
    pub meta_key: Option<String>,
}

/// A command of the snapshot reads that the check probes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotProbe {
    /// `SSCAN key 0 COUNT 1`.
    Scan(String),
    /// `GET key`.
    Get(String),
}

/// The commands that the check sends for one connection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProbePlan {
    /// The keys of the set probes: `SMISMEMBER key init-probe`, and `EXISTS key` when the key is checked.
    pub sets: Vec<(String, bool)>,
    /// The member keys of the keys layout: `EXISTS key`.
    pub keys: Vec<String>,
    /// The key of the first held lookup set (by name): `SCARD key`, then `SSCAN key 0 COUNT 1`. A refusal of these
    /// two does not fail the check.
    pub held: Option<String>,
    /// The snapshot reads.
    pub snapshots: Vec<SnapshotProbe>,
    /// The metadata key of the first segment (by name) that follows it: the `HMGET` of `probeMeta` reads it.
    pub meta_key: Option<String>,
}

impl ProbePlan {
    /// The plan of the segments of one connection: the probes of the namespaces, then the snapshot reads, within
    /// 16 (`PlanProbes`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Layout, MissingKey};
    /// use semaffore_core::{ProbePlan, ProbeSegment};
    ///
    /// let plan = ProbePlan::of(&[ProbeSegment {
    ///     name: "vip".to_owned(),
    ///     layout: Layout::Set,
    ///     key: "seg:vip".to_owned(),
    ///     missing: MissingKey::NotMember,
    ///     snapshot: false,
    ///     hold: true,
    ///     version_key: None,
    ///     meta_key: None,
    /// }]);
    /// assert!(plan.has_lookup_commands());
    /// assert_eq!(plan.sets, vec![("seg:vip".to_owned(), false)]);
    /// ```
    #[must_use]
    pub fn of(segments: &[ProbeSegment]) -> Self {
        let mut by_name: BTreeMap<&str, &ProbeSegment> = BTreeMap::new();
        for segment in segments {
            by_name.insert(segment.name.as_str(), segment);
        }
        let ordered: Vec<&ProbeSegment> = by_name.values().copied().collect();
        let (sets, keys) = namespaces(&ordered);
        let rules: HashSet<bool> = ordered
            .iter()
            .filter(|s| s.layout != Layout::Keys)
            .map(|s| s.missing == MissingKey::Unknown)
            .collect();
        let reserved = std::cmp::max(
            std::cmp::min(sets.len().saturating_add(keys.len()), 1),
            std::cmp::min(sets.len(), rules.len()),
        );
        let snapshots = snapshot_probes(&ordered, MAX_INIT_PROBES.saturating_sub(reserved));
        let room = MAX_INIT_PROBES.saturating_sub(snapshots.len());
        let sets: Vec<String> = sets.into_iter().take(room).collect();
        let keys: Vec<String> = keys
            .into_iter()
            .take(room.saturating_sub(sets.len()))
            .collect();
        let checked: HashSet<&str> = ordered
            .iter()
            .filter(|s| s.layout == Layout::Set && s.missing == MissingKey::Unknown)
            .map(|s| s.key.as_str())
            .collect();
        Self {
            sets: sets
                .into_iter()
                .map(|key| {
                    let check = checked.contains(key.as_str());
                    (key, check)
                })
                .collect(),
            keys,
            held: ordered
                .iter()
                .find(|s| s.hold && !s.snapshot)
                .map(|s| s.key.clone()),
            snapshots,
            meta_key: ordered.iter().find_map(|s| s.meta_key.clone()),
        }
    }

    /// Does the plan hold a lookup command (a command that runs in a transaction)? The `MULTI` probe is sent only then.
    #[must_use]
    pub const fn has_lookup_commands(&self) -> bool {
        !self.sets.is_empty() || !self.keys.is_empty()
    }
}

/// Add `probe` to the list of its layout, unless a list has it.
fn add_probe(layout: Layout, probe: String, sets: &mut Vec<String>, members: &mut Vec<String>) {
    if sets.contains(&probe) || members.contains(&probe) {
        return;
    }
    if layout == Layout::Keys {
        members.push(probe);
    } else {
        sets.push(probe);
    }
}

/// `ProbeKeys`: the probe key of each distinct namespace, the first of each class first.
fn namespaces(ordered: &[&ProbeSegment]) -> (Vec<String>, Vec<String>) {
    let mut sets: Vec<String> = Vec::new();
    let mut members: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for pass in [true, false] {
        for segment in ordered {
            let (namespace, probe, class) = probe_of(segment);
            let id = format!("{:?}|{namespace}|{class}", segment.layout);
            if seen.contains(&id)
                || sets.len().saturating_add(members.len()) >= MAX_INIT_PROBES
                || (pass && seen.contains(&class))
            {
                continue;
            }
            seen.insert(id);
            seen.insert(class);
            add_probe(segment.layout, probe, &mut sets, &mut members);
        }
    }
    (sets, members)
}

/// `probeOf`: the namespace of a segment, its probe key and its class.
fn probe_of(segment: &ProbeSegment) -> (String, String, String) {
    if segment.layout == Layout::Keys {
        return (
            segment.key.clone(),
            format!("{}{PROBE_ID}", segment.key),
            "Keys".to_owned(),
        );
    }
    let namespace = segment
        .key
        .split_once('{')
        .map_or(segment.key.as_str(), |(before, _)| before)
        .to_owned();
    let class = format!("{:?}|{:?}", segment.layout, segment.missing);
    (namespace, segment.key.clone(), class)
}

/// `SnapshotProbes`: `SSCAN` of the set of each snapshot segment, `GET` of its version key, each once, at most `budget`.
fn snapshot_probes(ordered: &[&ProbeSegment], budget: usize) -> Vec<SnapshotProbe> {
    let mut probes: Vec<SnapshotProbe> = Vec::new();
    let mut add = |probe: SnapshotProbe| {
        if !probes.contains(&probe) && probes.len() < budget {
            probes.push(probe);
        }
    };
    for segment in ordered.iter().filter(|s| s.snapshot) {
        if segment.layout == Layout::Set {
            add(SnapshotProbe::Scan(segment.key.clone()));
        }
        if let Some(key) = segment.version_key.as_deref().filter(|k| !k.is_empty()) {
            add(SnapshotProbe::Get(key.to_owned()));
        }
    }
    probes
}
