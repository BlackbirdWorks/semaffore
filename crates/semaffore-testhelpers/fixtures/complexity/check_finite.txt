fn check_finite(flag: &Flag, found: &mut Found<'_>) {
    for value in flag
        .metadata
        .iter()
        .flat_map(semaffore_config::Metadata::values)
    {
        if let Some(kind) = servable(value) {
            found.push(("metadata".to_owned(), kind));
        }
    }
    let rules = flag
        .targeting
        .iter()
        .flatten()
        .chain(flag.default_rule.iter());
    for rule in rules {
        if let Some(kind) = percentage_finite(rule) {
            found.push(("rules".to_owned(), kind));
        }
    }
    for (i, step) in flag.scheduled_rollout.iter().flatten().enumerate() {
        let path = format!("scheduledRollout[{i}]");
        for value in step
            .metadata
            .iter()
            .flat_map(semaffore_config::Metadata::values)
        {
            if let Some(kind) = servable(value) {
                found.push((path.clone(), kind));
            }
        }
        for value in step.variations.iter().flat_map(Variations::values) {
            if let Some(kind) = servable(value) {
                found.push((path.clone(), kind));
            }
        }
        for rule in step
            .targeting
            .iter()
            .flatten()
            .chain(step.default_rule.iter())
        {
            if let Some(kind) = percentage_finite(rule) {
                found.push((path.clone(), kind));
            }
        }
    }
}
