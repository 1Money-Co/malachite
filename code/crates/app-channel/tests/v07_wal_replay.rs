use std::fs;
use std::num::NonZeroU64;
use std::time::Duration;

use arc_malachitebft_app_channel::app::config::{
    ConsensusConfig, NodeConfig, ValuePayload, ValueSyncConfig,
};
use arc_malachitebft_app_channel::app::consensus::Input;
use arc_malachitebft_app_channel::app::types::core::{HeightParams, NilOrVal, Round, VoteType};
use arc_malachitebft_app_channel::{
    AppMsg, ConsensusContext, EngineBuilder, NetworkContext, NetworkIdentity, RequestContext,
    SyncContext, WalContext,
};
use malachitebft_engine::util::events::Event;
use malachitebft_test::codec::proto::ProtobufCodec;
use malachitebft_test::{
    Address, Ed25519Signer, Ed25519Verifier, Height, PrivateKey, TestContext, Validator,
    ValidatorSet, ValueId,
};
use rand::{rngs::StdRng, SeedableRng};

const ACTIVATION_HEIGHT: NonZeroU64 = NonZeroU64::new(3).unwrap();
const WAL: &str = "consensus.wal";
const FIXTURE: [(&str, &[u8]); 3] = [
    (
        WAL,
        include_bytes!("fixtures/v0.7-post-activation/consensus.wal"),
    ),
    (
        "consensus.wal.managed",
        include_bytes!("fixtures/v0.7-post-activation/consensus.wal.managed"),
    ),
    (
        "consensus.wal.checkpoint",
        include_bytes!("fixtures/v0.7-post-activation/consensus.wal.checkpoint"),
    ),
];
const PRECOMMIT_SIGNATURE: [u8; 64] = [
    0x97, 0x95, 0x8c, 0xef, 0x45, 0x39, 0x72, 0x25, 0x6e, 0xb0, 0x25, 0xca, 0xa5, 0x12, 0x96, 0x0b,
    0x5d, 0x73, 0xa5, 0x98, 0xc2, 0xe5, 0x90, 0xe6, 0xbb, 0x95, 0xb3, 0x54, 0x89, 0x3c, 0x0c, 0xf2,
    0x0d, 0xc3, 0x75, 0xa7, 0xea, 0xb5, 0x1d, 0xd5, 0x7e, 0xd8, 0x05, 0x11, 0x29, 0xf5, 0x24, 0x82,
    0xe3, 0x65, 0x02, 0x1d, 0xb0, 0x34, 0x77, 0x78, 0xc4, 0x45, 0x5f, 0x02, 0xe8, 0x2a, 0x17, 0x0f,
];

struct ReplayConfig {
    consensus: ConsensusConfig,
    value_sync: ValueSyncConfig,
}

impl NodeConfig for ReplayConfig {
    fn moniker(&self) -> &str {
        "v07-wal-replay"
    }

    fn consensus(&self) -> &ConsensusConfig {
        &self.consensus
    }

    fn consensus_mut(&mut self) -> &mut ConsensusConfig {
        &mut self.consensus
    }

    fn value_sync(&self) -> &ValueSyncConfig {
        &self.value_sync
    }

    fn value_sync_mut(&mut self) -> &mut ValueSyncConfig {
        &mut self.value_sync
    }
}

#[tokio::test]
async fn replays_post_activation_v07_wal() -> eyre::Result<()> {
    let home = tempfile::tempdir()?;
    for (name, bytes) in FIXTURE {
        fs::write(home.path().join(name), bytes)?;
    }

    let height = Height::new(4);
    let value_id = ValueId::new(0x1368c);
    let mut rng = StdRng::seed_from_u64(0x42);
    // The v0.7 harness reserves the first test key for nodes configured to share a key.
    let _shared_key = PrivateKey::generate(&mut rng);
    let private_key = PrivateKey::generate(&mut rng);
    let public_key = private_key.public_key();
    let address = Address::from_public_key(&public_key);
    let validators = ValidatorSet::new(vec![Validator::new(public_key, 100)]);

    let mut config = ReplayConfig {
        consensus: ConsensusConfig {
            value_payload: ValuePayload::ProposalAndParts,
            ..Default::default()
        },
        value_sync: ValueSyncConfig {
            enabled: false,
            ..Default::default()
        },
    };
    config.consensus.p2p.listen_addr = "/ip4/127.0.0.1/tcp/0".parse()?;
    let identity = NetworkIdentity::new(
        config.moniker().to_owned(),
        libp2p_identity::Keypair::generate_ed25519(),
        None,
    );
    let (mut channels, engine) = EngineBuilder::new(TestContext::default(), config)
        .with_default_wal(
            WalContext::new(home.path().join(WAL), ProtobufCodec)
                .with_minimum_replay_height(ACTIVATION_HEIGHT),
        )
        .with_default_network(NetworkContext::new(identity, ProtobufCodec))
        .with_default_consensus(ConsensusContext::new_validator(
            address,
            Box::new(Ed25519Verifier),
            Box::new(Ed25519Signer::new(private_key)),
        ))
        .with_default_sync(SyncContext::new(ProtobufCodec))
        .with_default_request(RequestContext::new(16))
        .build()
        .await?;

    let mut events = channels.events.subscribe();
    let replay = tokio::time::timeout(Duration::from_secs(10), async {
        let mut replayed_precommit = false;
        let mut decided = false;
        let mut finished_replay = false;
        while !(replayed_precommit && decided && finished_replay) {
            tokio::select! {
                event = events.recv() => match event? {
                    Event::WalReplayBegin(replay_height, count) => {
                        assert_eq!((replay_height, count), (height, 4));
                    }
                    Event::WalReplayEntry(Input::Vote(vote)) if vote.typ == VoteType::Precommit => {
                        assert_eq!((vote.height, vote.round), (height, Round::ZERO));
                        assert_eq!(vote.value, NilOrVal::Val(value_id));
                        assert_eq!(vote.validator_address, address);
                        assert_eq!(vote.signature.to_bytes(), PRECOMMIT_SIGNATURE);
                        replayed_precommit = true;
                    }
                    Event::WalReplayDone(replay_height) => {
                        assert_eq!(replay_height, height);
                        finished_replay = true;
                    }
                    Event::WalReplayError(error) => eyre::bail!("historical WAL replay failed: {error}"),
                    _ => {}
                },
                message = channels.consensus.recv() => match message.expect("application channel closed") {
                    AppMsg::ConsensusReady { reply } => {
                        let params = HeightParams::new(
                            validators.clone(),
                            Default::default(),
                            Some(Duration::from_secs(60)),
                        );
                        reply.send((height, params)).expect("send start height");
                    }
                    AppMsg::StartedRound { reply_value, .. } => {
                        reply_value.send(Vec::new()).expect("send empty application recovery state");
                    }
                    AppMsg::Decided { certificate, reply, .. } => {
                        assert_eq!((certificate.height, certificate.round), (height, Round::ZERO));
                        assert_eq!(certificate.value_id, value_id);
                        let [signed] = certificate.commit_signatures.as_slice() else {
                            eyre::bail!("expected one historical precommit in the commit certificate");
                        };
                        assert_eq!(signed.address, address);
                        assert_eq!(signed.signature.to_bytes(), PRECOMMIT_SIGNATURE);
                        reply.send(()).expect("acknowledge decision");
                        decided = true;
                    }
                    _ => {}
                }
            }
        }
        eyre::Ok(())
    }).await;

    engine.shutdown(None).await?;
    replay??;
    assert!(engine.safety_hang.borrow().is_none());
    for (name, bytes) in FIXTURE {
        assert_eq!(
            fs::read(home.path().join(name))?,
            bytes,
            "replay changed {name}"
        );
    }
    Ok(())
}
