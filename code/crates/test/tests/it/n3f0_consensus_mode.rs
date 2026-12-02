use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use malachitebft_app::events::Event;
use malachitebft_config::ValuePayload;
use malachitebft_core_consensus::SignedConsensusMsg;
use malachitebft_core_types::{Proposal as _, ValueOrigin};

use crate::{HandlerResult, TestBuilder, TestParams};

async fn run_test(params: TestParams) {
    const HEIGHT: u64 = 5;

    let mut test = TestBuilder::<()>::new();

    test.add_node().start().wait_until(HEIGHT).success();
    test.add_node().start().wait_until(HEIGHT).success();
    test.add_node().start().wait_until(HEIGHT).success();

    test.build()
        .run_with_params(Duration::from_secs(30), params)
        .await
}

#[tokio::test]
pub async fn parts_only() {
    let params = TestParams {
        value_payload: ValuePayload::PartsOnly,
        ..Default::default()
    };

    run_test(params).await
}

#[tokio::test]
pub async fn proposal_and_parts() {
    let params = TestParams {
        value_payload: ValuePayload::ProposalAndParts,
        ..Default::default()
    };

    run_test(params).await
}

#[tokio::test]
#[ignore] // Test app does not support proposal-only mode
pub async fn proposal_only() {
    let params = TestParams {
        value_payload: ValuePayload::ProposalOnly,
        ..Default::default()
    };

    run_test(params).await
}

#[tokio::test]
async fn scheduled_proposal_mode_switches_live_network() {
    const ACTIVATION: u64 = 3;
    let mut test = TestBuilder::<()>::new();
    let published_at_activation = Arc::new(AtomicBool::new(false));
    for _ in 0..3 {
        let published_at_activation = Arc::clone(&published_at_activation);
        test.add_node()
            .start()
            .on_event(move |event, _| {
                match event {
                    Event::Published(SignedConsensusMsg::Proposal(proposal)) => {
                        let height = proposal.message.height().as_u64();
                        assert!(height >= ACTIVATION);
                        if height == ACTIVATION {
                            published_at_activation.store(true, Ordering::SeqCst);
                        }
                    }
                    Event::StartedHeight(height, _) if height.as_u64() > ACTIVATION => {
                        return Ok(HandlerResult::ContinueTest);
                    }
                    _ => {}
                }
                Ok(HandlerResult::WaitForNextEvent)
            })
            .success();
    }
    let params = TestParams {
        value_payload: ValuePayload::PartsOnly,
        proposal_and_parts_height: Some(ACTIVATION),
        ..TestParams::default()
    };
    test.build()
        .run_with_params(Duration::from_secs(30), params)
        .await;
    assert!(published_at_activation.load(Ordering::SeqCst));
}

#[tokio::test]
async fn lagging_node_syncs_across_proposal_mode_activation() {
    const ACTIVATION: u64 = 3;
    let mut test = TestBuilder::<(bool, bool)>::new();
    for _ in 0..2 {
        test.add_node()
            .with_voting_power(10)
            .start()
            .wait_until(ACTIVATION + 4)
            .success();
    }

    test.add_node()
        .full_node()
        .disable_consensus()
        .start_after(1, Duration::from_secs(2))
        .on_event(|event, (legacy, activated)| {
            match event {
                Event::ReceivedProposedValue(value, ValueOrigin::Sync) => {
                    let height = value.height.as_u64();
                    *legacy |= height == ACTIVATION - 1;
                    *activated |= height == ACTIVATION;
                }
                Event::Decided { commit_certificate }
                    if commit_certificate.height.as_u64() == ACTIVATION + 1 =>
                {
                    assert!(
                        *legacy && *activated,
                        "expected certified sync on both sides of activation"
                    );
                    return Ok(HandlerResult::ContinueTest);
                }
                _ => {}
            }
            Ok(HandlerResult::WaitForNextEvent)
        })
        .success();

    test.build()
        .run_with_params(
            Duration::from_secs(30),
            TestParams {
                enable_value_sync: true,
                value_payload: ValuePayload::PartsOnly,
                proposal_and_parts_height: Some(ACTIVATION),
                ..TestParams::default()
            },
        )
        .await;
}
