use std::io;
use std::marker::PhantomData;
use std::num::NonZeroU64;
use std::path::PathBuf;

use eyre::eyre;
use ractor::{async_trait, Actor, ActorProcessingErr, ActorRef, RpcReplyPort, SpawnErr};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info, warn};

use malachitebft_core_consensus::Input;
use malachitebft_core_types::Context;
use malachitebft_metrics::SharedRegistry;
use malachitebft_wal as wal;

use crate::node::NodeRef;

mod entry;
mod iter;
mod thread;

pub use entry::WalCodec;
pub use entry::{decode_entry, encode_entry};
pub use iter::log_entries;

pub type WalRef<Ctx> = ActorRef<Msg<Ctx>>;

pub struct Wal<Ctx, Codec> {
    span: tracing::Span,
    _marker: PhantomData<(Ctx, Codec)>,
}

impl<Ctx, Codec> Wal<Ctx, Codec>
where
    Ctx: Context,
    Codec: WalCodec<Ctx>,
{
    pub fn new(span: tracing::Span) -> Self {
        Self {
            span,
            _marker: PhantomData,
        }
    }

    pub async fn spawn(
        _ctx: &Ctx,
        codec: Codec,
        path: PathBuf,
        _metrics: SharedRegistry,
        span: tracing::Span,
        node: NodeRef,
    ) -> Result<WalRef<Ctx>, SpawnErr> {
        Self::spawn_with_replay_floor(_ctx, codec, path, _metrics, span, node, None).await
    }

    pub async fn spawn_with_replay_floor(
        _ctx: &Ctx,
        codec: Codec,
        path: PathBuf,
        _metrics: SharedRegistry,
        span: tracing::Span,
        node: NodeRef,
        minimum_replay_height: Option<NonZeroU64>,
    ) -> Result<WalRef<Ctx>, SpawnErr> {
        let (actor_ref, _) = Actor::spawn(
            None,
            Self::new(span),
            Args {
                path,
                codec,
                node,
                minimum_replay_height,
            },
        )
        .await?;
        Ok(actor_ref)
    }
}

pub type WalReply<T> = RpcReplyPort<eyre::Result<T>>;

#[derive(Debug)]
pub(crate) struct WalAhead(pub u64);

impl std::fmt::Display for WalAhead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "WAL requires the application to reach height {} before signing can resume",
            self.0
        )
    }
}

impl std::error::Error for WalAhead {}

pub enum Msg<Ctx: Context> {
    StartedHeight(Ctx::Height, WalReply<Vec<io::Result<Input<Ctx>>>>),
    Reset(Ctx::Height, WalReply<()>),
    Append(Ctx::Height, Input<Ctx>, WalReply<()>),
    Flush(WalReply<()>),
    LivenessProbe(RpcReplyPort<()>),
    Dump,
}

pub struct Args<Codec> {
    pub path: PathBuf,
    pub codec: Codec,
    pub node: NodeRef,
    pub minimum_replay_height: Option<NonZeroU64>,
}

pub struct State<Ctx: Context> {
    height: Option<Ctx::Height>,
    wal_sender: mpsc::Sender<self::thread::WalMsg<Ctx>>,
    thread_handle: Option<std::thread::JoinHandle<()>>,
}

impl<Ctx, Codec> Wal<Ctx, Codec>
where
    Ctx: Context,
    Codec: WalCodec<Ctx>,
{
    async fn handle_msg(
        &self,
        _myself: WalRef<Ctx>,
        msg: Msg<Ctx>,
        state: &mut State<Ctx>,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            Msg::StartedHeight(height, reply_to) => {
                if state.height == Some(height) {
                    debug!(%height, "WAL already at height, returning empty entries");
                    reply_to
                        .send(Ok(Vec::new()))
                        .map_err(|e| eyre!("Failed to send reply: {e}"))?;
                    return Ok(());
                }

                self.started_height(state, height, reply_to).await?;
            }

            Msg::Reset(height, reply_to) => {
                self.reset(state, height, reply_to).await?;
            }

            Msg::Append(height, entry, reply_to) => {
                if state.height != Some(height) {
                    warn!(
                        wal.height = ?state.height, entry.height = %height,
                        "Refusing append at mismatched height: {entry:?}"
                    );

                    reply_to
                        .send(Err(eyre!(
                            "refused append at height {height}: confirmed WAL height is {:?}",
                            state.height
                        )))
                        .map_err(|e| eyre!("Failed to send reply: {e}"))?;
                } else {
                    self.write_log(state, entry, reply_to).await?;
                }
            }

            Msg::Flush(reply_to) => {
                self.flush_log(state, reply_to).await?;
            }

            Msg::LivenessProbe(reply_to) => {
                let (tx, rx) = oneshot::channel();
                state
                    .wal_sender
                    .send(self::thread::WalMsg::LivenessProbe(tx))
                    .await?;
                rx.await??;
                let _ = reply_to.send(());
            }

            Msg::Dump => {
                state.wal_sender.send(self::thread::WalMsg::Dump).await?;
            }
        }

        Ok(())
    }

    async fn reset(
        &self,
        state: &mut State<Ctx>,
        height: Ctx::Height,
        reply_to: WalReply<()>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        state
            .wal_sender
            .send(self::thread::WalMsg::Reset(height, tx))
            .await?;

        let result = rx.await?;
        if result.is_ok() {
            state.height = Some(height);
        }

        reply_to
            .send(result)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }

    async fn started_height(
        &self,
        state: &mut State<Ctx>,
        height: Ctx::Height,
        reply_to: WalReply<Vec<io::Result<Input<Ctx>>>>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        state
            .wal_sender
            .send(self::thread::WalMsg::StartedHeight(height, tx))
            .await?;

        let to_replay = rx.await?;
        if to_replay.is_ok() {
            state.height = Some(height);
        }

        reply_to
            .send(to_replay)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }

    async fn write_log(
        &self,
        state: &mut State<Ctx>,
        entry: Input<Ctx>,
        reply_to: WalReply<()>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        state
            .wal_sender
            .send(self::thread::WalMsg::Append(entry, tx))
            .await?;

        let result = rx.await?;

        reply_to
            .send(result)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }

    async fn flush_log(
        &self,
        state: &mut State<Ctx>,
        reply_to: WalReply<()>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        state
            .wal_sender
            .send(self::thread::WalMsg::Flush(tx))
            .await?;

        let result = rx.await?;

        reply_to
            .send(result)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }
}

#[async_trait]
impl<Ctx, Codec> Actor for Wal<Ctx, Codec>
where
    Ctx: Context,
    Codec: WalCodec<Ctx>,
{
    type Msg = Msg<Ctx>;
    type Arguments = Args<Codec>;
    type State = State<Ctx>;

    #[tracing::instrument(
        name = "wal.pre_start",
        parent = &self.span,
        skip_all,
    )]
    async fn pre_start(
        &self,
        _myself: WalRef<Ctx>,
        args: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        let Args {
            path,
            codec,
            node,
            minimum_replay_height,
        } = args;
        let (log, codec) = tokio::task::spawn_blocking(move || {
            let log = wal::RecoveryLog::open_with_replay_floor(
                &path,
                |bytes| decode_entry::<Ctx, _, _>(&codec, io::Cursor::new(bytes)).map(|_| ()),
                minimum_replay_height,
            )?;
            if let Some(archive) = log.recovered_tail() {
                warn!(archive = %archive.display(), "Recovered incomplete uncommitted WAL frame");
            }
            info!("Opened WAL at {}", path.display());
            Ok::<_, io::Error>((log, codec))
        })
        .await??;

        let (tx, rx) = mpsc::channel(100);

        // Spawn a system thread to perform blocking WAL operations.
        // It holds a NodeRef to signal a safety failure if it panics —
        // otherwise the WAL actor would outlive its dead worker and stall
        // consensus silently.
        let handle = self::thread::spawn(self.span.clone(), log, codec, rx, node);

        Ok(State {
            height: None,
            wal_sender: tx,
            thread_handle: Some(handle),
        })
    }

    #[tracing::instrument(
        name = "wal",
        parent = &self.span,
        skip_all,
        fields(height = ?span_height(state.height, &msg)),
    )]
    async fn handle(
        &self,
        myself: WalRef<Ctx>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        if let Err(e) = self.handle_msg(myself, msg, state).await {
            error!("Failed to handle WAL message: {e}");
        }

        Ok(())
    }

    #[tracing::instrument(
        name = "wal.post_stop",
        parent = &self.span,
        skip_all,
        fields(height = ?state.height),
    )]
    async fn post_stop(
        &self,
        _: WalRef<Ctx>,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        info!("Shutting down WAL");

        let _ = state.wal_sender.send(self::thread::WalMsg::Shutdown).await;
        if let Some(handle) = state.thread_handle.take() {
            tokio::task::spawn_blocking(move || handle.join())
                .await?
                .map_err(|_| eyre!("WAL worker panicked during shutdown"))?;
        }

        Ok(())
    }
}

/// Use the height we are about to start instead of the current height
/// for the tracing span of the WAL actor when starting a new height.
fn span_height<Ctx: Context>(height: Option<Ctx::Height>, msg: &Msg<Ctx>) -> Option<Ctx::Height> {
    if let Msg::StartedHeight(h, _) = msg {
        Some(*h)
    } else {
        height
    }
}
