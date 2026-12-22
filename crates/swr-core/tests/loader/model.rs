//! Public-protocol model; no clock advances, retries, or internal flight IDs.

use std::sync::Arc;

use proptest::prelude::*;
use swr_core::{CancellationPolicy, QueryOptions, SwrClient};

use super::{Loader, settle};
use crate::common::TestRuntime;

#[derive(Clone, Debug)]
enum Step {
    Subscribe,
    Unsubscribe,
    Complete(u32),
    Refresh,
    Set(u32),
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    prop::collection::vec(
        prop_oneof![
            Just(Step::Subscribe),
            Just(Step::Unsubscribe),
            (1..10_u32).prop_map(Step::Complete),
            Just(Step::Refresh),
            (1..10_u32).prop_map(Step::Set),
        ],
        1..40,
    )
}

#[derive(Clone, Copy)]
enum Demand {
    Consumers,
    Background,
}

struct Model {
    data: Option<u32>,
    pending: Option<Demand>,
    starts: u32,
    drops: u32,
}

async fn exercise(policy: CancellationPolicy, steps: &[Step]) {
    let options = QueryOptions::default();
    let client = SwrClient::builder()
        .cancellation_policy(policy)
        .default_options(options.clone())
        .build(Arc::new(TestRuntime));
    let loader = Loader::new(&client);
    // Prepare the gate before subscribe can schedule the loader constructor.
    let mut gate = Some(loader.gate());
    let mut handles = vec![client.subscribe("k", loader.fetcher(), options.clone())];
    let mut model = Model {
        data: None,
        pending: Some(Demand::Consumers),
        starts: 1,
        drops: 0,
    };
    settle().await;

    for (index, step) in steps.iter().enumerate() {
        match *step {
            Step::Subscribe => {
                if model.data.is_none() && model.pending.is_none() {
                    gate = Some(loader.gate());
                    model.pending = Some(Demand::Consumers);
                    model.starts += 1;
                }
                handles.push(client.subscribe("k", loader.fetcher(), options.clone()));
            }
            Step::Unsubscribe => {
                drop(handles.pop());
                if handles.is_empty()
                    && matches!(model.pending, Some(Demand::Consumers))
                    && policy == CancellationPolicy::CancelWhenUnused
                {
                    model.pending = None;
                    model.drops += 1;
                    settle().await;
                    assert!(gate.take().unwrap().send(Ok(99)).is_err());
                }
            }
            Step::Complete(value) if model.pending.is_some() => {
                gate.take().unwrap().send(Ok(value)).unwrap();
                model.data = Some(value);
                model.pending = None;
                model.drops += 1;
            }
            // Idle explicit refresh has background intent even if observers
            // subsequently join and leave. Avoid ambiguous intent promotion.
            Step::Refresh if handles.is_empty() && model.pending.is_none() => {
                gate = Some(loader.gate());
                client.revalidate::<_, u32, String>("k");
                model.pending = Some(Demand::Background);
                model.starts += 1;
            }
            // Restrict writes to idle: KeepRunning may retain superseded work
            // outside the observable current request, which this model omits.
            Step::Set(value) if model.pending.is_none() => {
                client.set::<_, u32, String>("k", value);
                model.data = Some(value);
            }
            _ => {}
        }
        settle().await;
        assert_eq!(
            loader.starts(),
            model.starts,
            "step {index}: {step:?}, {policy:?}"
        );
        assert_eq!(
            loader.drops(),
            model.drops,
            "step {index}: {step:?}, {policy:?}"
        );
        let snapshot = client.peek::<_, u32, String>("k").unwrap();
        assert_eq!(snapshot.data.as_deref().copied(), model.data);
        assert_eq!(snapshot.is_validating, model.pending.is_some());
        assert!(snapshot.error.is_none());
        for handle in &handles {
            let snapshot = handle.snapshot();
            assert_eq!(snapshot.data.as_deref().copied(), model.data);
            assert_eq!(snapshot.is_validating, model.pending.is_some());
            assert!(snapshot.error.is_none());
        }
    }
    // Drain even detached background work instead of abandoning a live gate.
    if let Some(gate) = gate {
        gate.send(Ok(99)).unwrap();
        settle().await;
    }
}

proptest! {
    #[test]
    fn subscriptions_match_public_model(sequence in steps()) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            for policy in [CancellationPolicy::KeepRunning, CancellationPolicy::CancelWhenUnused] {
                exercise(policy, &sequence).await;
            }
        });
    }
}
