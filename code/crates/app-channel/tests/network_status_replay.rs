use std::time::Duration;

use arc_malachitebft_app_channel::app::config::{ConsensusConfig, ValueSyncConfig};
use arc_malachitebft_app_channel::app::engine::network::{
    Msg, NetworkEvent, NetworkIdentity, NetworkRef, Status, Subscriber,
};
use arc_malachitebft_app_channel::app::engine::util::output_port::{
    OutputPort, OutputPortSubscriberTrait,
};
use arc_malachitebft_app_channel::app::metrics::SharedRegistry;
use arc_malachitebft_app_channel::app::types::{codec::Codec, sync, Keypair, PeerId};
use arc_malachitebft_app_channel::spawn::spawn_network_actor;
use malachitebft_network::{Channel, Event};
use malachitebft_test::codec::proto::ProtobufCodec;
use malachitebft_test::{Height, TestContext};
use tokio::sync::mpsc;

type TestEvent = NetworkEvent<TestContext>;

struct Snapshot(mpsc::UnboundedSender<TestEvent>);

impl OutputPortSubscriberTrait<TestEvent> for Snapshot {
    // Observe only the initial snapshot. Dropping the subscriber closes this channel.
    fn subscribe_to_port(&self, _: &OutputPort<TestEvent>) {}
}

impl Subscriber<TestEvent> for Snapshot {
    fn send(&self, event: TestEvent) {
        self.0.send(event).unwrap();
    }
}

async fn snapshot(network: &NetworkRef<TestContext>) -> Vec<TestEvent> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    network
        .cast(Msg::Subscribe(Box::new(Snapshot(tx))))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut events = Vec::new();
        while let Some(event) = rx.recv().await {
            events.push(event);
        }
        events
    })
    .await
    .expect("receive initial network snapshot")
}

#[tokio::test]
async fn late_subscribers_get_the_latest_status_only_while_the_peer_is_connected() {
    let identity = NetworkIdentity::new(
        "status-replay-test".to_owned(),
        Keypair::generate_ed25519(),
        None,
    );
    let mut config = ConsensusConfig::default();
    config.p2p.listen_addr = "/ip4/127.0.0.1/tcp/0".parse().unwrap();
    let (network, _control) = spawn_network_actor(
        identity,
        &config,
        &ValueSyncConfig::default(),
        &SharedRegistry::new(Default::default(), None),
        ProtobufCodec,
    )
    .await
    .unwrap();
    let peer = PeerId::random();
    network
        .cast(Msg::NewEvent(Event::PeerConnected(peer)))
        .unwrap();
    for tip in [Height::new(5), Height::new(7)] {
        let status = sync::Status::<TestContext> {
            peer_id: peer,
            tip_height: tip,
            history_min_height: Height::new(3),
        };
        let bytes = ProtobufCodec.encode(&status).unwrap();
        network
            .cast(Msg::NewEvent(Event::ConsensusMessage(
                Channel::Sync,
                peer,
                None,
                bytes,
            )))
            .unwrap();
    }
    let statuses = snapshot(&network)
        .await
        .into_iter()
        .filter(|event| matches!(event, TestEvent::Status(..)))
        .collect::<Vec<_>>();
    assert_eq!(
        statuses,
        vec![TestEvent::Status(
            peer,
            Status::new(Height::new(7), Height::new(3))
        )]
    );

    network
        .cast(Msg::NewEvent(Event::PeerDisconnected(peer)))
        .unwrap();
    assert!(!snapshot(&network)
        .await
        .iter()
        .any(|event| matches!(event, TestEvent::Status(..))));
    network.stop_and_wait(None, None).await.unwrap();
}
