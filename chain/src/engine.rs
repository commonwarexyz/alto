use crate::{
    application::Application,
    handoffs::Handoffs,
    indexer::{self, Client},
};
use alto_types::{Block, Finalization, PublicKey, Scheme, EPOCH, EPOCH_LENGTH};
use commonware_broadcast::buffered;
use commonware_consensus::{
    simplex::{
        self,
        elector::{self, RoundRobin},
        marshal::{
            self,
            core::Actor as MarshalActor,
            resolver::handler,
            standard::{Deferred, Standard},
        },
        Engine as Consensus,
    },
    types::{Epoch, FixedEpocher, TermLength, ViewDelta},
    Reporters,
};
use commonware_cryptography::{
    blake3::{Blake3, Digest},
    certificate::ConstantProvider,
    Digested, Digestible as _,
};
use commonware_p2p::{Blocker, Provider, Receiver, Sender};
use commonware_parallel::Strategy;
use commonware_resolver::TargetedResolver;
use commonware_runtime::{
    buffer::paged::{page_size, CacheRef},
    spawn_cell, Clock, ContextCell, Handle, Metrics, Spawner, Storage,
};
use commonware_storage::{archive::immutable, queue};
use commonware_utils::{NZUsize, NonZeroDuration, NZU64};
use futures::future::try_join_all;
use governor::clock::Clock as GClock;
use rand::{CryptoRng, Rng};
use std::{
    num::{NonZero, NonZeroUsize},
    sync::Arc,
    time::{Duration, Instant},
};
use tracing::{error, info, warn};

/// Reporter type for [simplex::Engine].
type Reporter<E, C, CS> =
    Reporters<Handoffs<CS>, Reporters<Option<indexer::Pusher<E, C, CS>>, Marshaled<E, CS>>>;

/// To better support peers near tip during network instability, we multiply
/// the consensus activity timeout by this factor.
const SYNCER_ACTIVITY_TIMEOUT_MULTIPLIER: u64 = 10;
const PRUNABLE_ITEMS_PER_SECTION: NonZero<u64> = NZU64!(4_096);
const QUEUE_ITEMS_PER_SECTION: NonZero<u64> = NZU64!(128);
const IMMUTABLE_ITEMS_PER_SECTION: NonZero<u64> = NZU64!(262_144);
const FREEZER_TABLE_RESIZE_FREQUENCY: u8 = 4;
const FREEZER_TABLE_RESIZE_CHUNK_SIZE: u32 = 2u32.pow(16); // 3MB
const FREEZER_JOURNAL_TARGET_SIZE: u64 = 1024 * 1024 * 1024; // 1GB
const FREEZER_JOURNAL_COMPRESSION: Option<u8> = Some(3);
const REPLAY_BUFFER: NonZero<usize> = NZUsize!(8 * 1024 * 1024); // 8MB
const WRITE_BUFFER: NonZero<usize> = NZUsize!(64 * 1024); // 64KB
const PAGE_CACHE_PHYSICAL_PAGE_SIZE: u32 = 4_096;
const PAGE_CACHE_PAGE_SIZE: NonZero<u16> = page_size(PAGE_CACHE_PHYSICAL_PAGE_SIZE);
const PAGE_CACHE_CAPACITY: NonZero<usize> = NZUsize!(8_192); // 32MB
const MAX_REPAIR: NonZero<usize> = NZUsize!(20);
const MAX_PENDING_ACKS: NonZero<usize> = NZUsize!(16);
const FETCH_RETRY_DELAY: Duration = Duration::from_millis(100);
const STABLE_LEADER_STALL_TIMEOUT: Duration = Duration::from_secs(12);

/// Round-robin leader election used for both rotating and stable leaders.
pub type Elector = RoundRobin<Blake3>;

/// Builds rotating leader election: a new round-robin leader for every view.
pub fn rotating_elector() -> Elector {
    RoundRobin::default()
}

/// Builds stable leader election with a bounded optimistic view window.
pub fn stable_elector(term_length: NonZero<u32>, optimistic_views: u64) -> Elector {
    RoundRobin::default().with_term(
        TermLength::new(term_length),
        STABLE_LEADER_STALL_TIMEOUT,
        ViewDelta::new(optimistic_views),
    )
}

/// Configuration for the [Engine].
pub struct Config<
    B: Blocker<PublicKey = PublicKey>,
    P: Provider<PublicKey = PublicKey>,
    C: Client<CS>,
    S: Strategy,
    CS: Scheme,
    L: elector::Config<CS>,
> {
    pub blocker: B,
    pub provider: P,
    pub partition_prefix: String,
    pub blocks_freezer_table_initial_size: u32,
    pub finalized_freezer_table_initial_size: u32,
    pub me: PublicKey,
    pub scheme: CS,
    pub elector: L,
    pub mailbox_size: usize,
    pub deque_size: usize,
    pub block_size: u32,
    /// Minimum interval from the parent's timestamp in milliseconds. Zero disables pacing.
    pub proposal_delay_ms: u64,

    pub leader_timeout: Duration,
    pub certification_timeout: Duration,
    pub nullify_retry: Duration,
    pub fetch_timeout: NonZeroDuration,
    pub activity_timeout: ViewDelta,
    pub skip_timeout: Duration,
    pub backfiller_max_active: NonZeroUsize,
    pub backfiller_retry: Duration,

    pub strategy: S,

    pub indexer: Option<C>,
}

type Marshaled<E, CS> = Deferred<E, CS, Application<CS>, Block, FixedEpocher>;

/// The engine that drives the [Application].
#[allow(clippy::type_complexity)]
pub struct Engine<E, B, P, S, C, CS, L>
where
    E: Clock + GClock + Rng + CryptoRng + Spawner + Storage + Metrics,
    B: Blocker<PublicKey = PublicKey>,
    P: Provider<PublicKey = PublicKey>,
    S: Strategy,
    C: Client<CS>,
    CS: Scheme,
    L: elector::Config<CS>,
{
    context: ContextCell<E>,

    buffer: buffered::Engine<E, PublicKey, Block, P, B, S>,
    buffer_mailbox: buffered::Mailbox<PublicKey, Block>,
    marshal: MarshalActor<
        E,
        Standard<Block>,
        ConstantProvider<CS, Epoch>,
        immutable::Archive<E, Digest, Finalization<CS>>,
        immutable::Archive<E, Digest, Arc<Block>>,
        FixedEpocher,
        S,
    >,
    application: Application<CS>,

    consensus:
        Consensus<E, CS, L, B, Digest, Marshaled<E, CS>, Marshaled<E, CS>, Reporter<E, C, CS>, S>,

    consumer: Option<indexer::Consumer<E, C, CS>>,
}

impl<E, B, P, S, C, CS, L> Engine<E, B, P, S, C, CS, L>
where
    E: Clock + GClock + Rng + CryptoRng + Spawner + Storage + Metrics,
    B: Blocker<PublicKey = PublicKey>,
    P: Provider<PublicKey = PublicKey>,
    S: Strategy,
    C: Client<CS>,
    CS: Scheme,
    L: elector::Config<CS>,
{
    /// Create a new [Engine].
    pub async fn new(context: E, cfg: Config<B, P, C, S, CS, L>) -> Self {
        let mailbox_size =
            NonZeroUsize::new(cfg.mailbox_size).expect("mailbox size must be non-zero");

        // Keep the proposal delay below the leader timeout so pacing a recent parent
        // leaves time to propose.
        let proposal_delay_ms = cfg.proposal_delay_ms;
        assert!(
            Duration::from_millis(proposal_delay_ms) < cfg.leader_timeout,
            "proposal delay must be shorter than the leader timeout"
        );

        // Create the buffer
        let (buffer, buffer_mailbox) = buffered::Engine::new(
            context.child("buffer"),
            buffered::Config {
                public_key: cfg.me,
                mailbox_size,
                deque_size: cfg.deque_size,
                priority: true,
                codec_config: Block::codec_config(cfg.block_size),
                peer_provider: cfg.provider,
                blocker: cfg.blocker.clone(),
                strategy: cfg.strategy.clone(),
            },
        );

        // Create the page cache
        let page_cache = CacheRef::new(PAGE_CACHE_PAGE_SIZE, PAGE_CACHE_CAPACITY);

        // Validators retain all finalized history, so both archives are immutable: they never
        // prune and keep their key index on disk rather than in memory.
        let start = Instant::now();
        let finalizations_by_height = immutable::Archive::init(
            context.child("finalizations_by_height"),
            immutable::Config {
                metadata_partition: format!(
                    "{}-finalizations-by-height-metadata",
                    cfg.partition_prefix
                ),
                freezer_table_partition: format!(
                    "{}-finalizations-by-height-freezer-table",
                    cfg.partition_prefix
                ),
                freezer_table_initial_size: cfg.finalized_freezer_table_initial_size,
                freezer_table_resize_frequency: FREEZER_TABLE_RESIZE_FREQUENCY,
                freezer_table_resize_chunk_size: FREEZER_TABLE_RESIZE_CHUNK_SIZE,
                freezer_key_partition: format!(
                    "{}-finalizations-by-height-freezer-key-journal",
                    cfg.partition_prefix
                ),
                freezer_key_page_cache: page_cache.clone(),
                freezer_key_write_buffer: WRITE_BUFFER,
                freezer_value_partition: format!(
                    "{}-finalizations-by-height-freezer-value-journal",
                    cfg.partition_prefix
                ),
                freezer_value_write_buffer: WRITE_BUFFER,
                freezer_value_target_size: FREEZER_JOURNAL_TARGET_SIZE,
                // WOTS+C finalization certificates are pseudorandom BLAKE3 hashes (incompressible).
                freezer_value_compression: None,
                ordinal_partition: format!(
                    "{}-finalizations-by-height-ordinal",
                    cfg.partition_prefix
                ),
                ordinal_write_buffer: WRITE_BUFFER,
                items_per_section: IMMUTABLE_ITEMS_PER_SECTION,
                codec_config: CS::certificate_codec_config_unbounded(),
                replay_buffer: REPLAY_BUFFER,
            },
        )
        .await
        .expect("failed to initialize finalizations by height archive");
        info!(elapsed = ?start.elapsed(), "restored finalizations by height archive");

        // Initialize finalized blocks
        let start = Instant::now();
        let finalized_blocks = immutable::Archive::init(
            context.child("finalized_blocks"),
            immutable::Config {
                metadata_partition: format!("{}-finalized_blocks-metadata", cfg.partition_prefix),
                freezer_table_partition: format!(
                    "{}-finalized_blocks-freezer-table",
                    cfg.partition_prefix
                ),
                freezer_table_initial_size: cfg.blocks_freezer_table_initial_size,
                freezer_table_resize_frequency: FREEZER_TABLE_RESIZE_FREQUENCY,
                freezer_table_resize_chunk_size: FREEZER_TABLE_RESIZE_CHUNK_SIZE,
                freezer_key_partition: format!(
                    "{}-finalized-blocks-freezer-key-journal",
                    cfg.partition_prefix
                ),
                freezer_key_page_cache: page_cache.clone(),
                freezer_key_write_buffer: WRITE_BUFFER,
                freezer_value_partition: format!(
                    "{}-finalized-blocks-freezer-value-journal",
                    cfg.partition_prefix
                ),
                freezer_value_write_buffer: WRITE_BUFFER,
                freezer_value_target_size: FREEZER_JOURNAL_TARGET_SIZE,
                freezer_value_compression: FREEZER_JOURNAL_COMPRESSION,
                ordinal_partition: format!("{}-finalized-blocks-ordinal", cfg.partition_prefix),
                ordinal_write_buffer: WRITE_BUFFER,
                items_per_section: IMMUTABLE_ITEMS_PER_SECTION,
                codec_config: Block::codec_config(cfg.block_size),
                replay_buffer: REPLAY_BUFFER,
            },
        )
        .await
        .expect("failed to initialize finalized blocks archive");
        info!(elapsed = ?start.elapsed(), "restored finalized blocks archive");

        // Create marshal
        let scheme = cfg.scheme;
        let provider = ConstantProvider::new(scheme.clone());
        let epocher = FixedEpocher::new(EPOCH_LENGTH);
        let genesis = Block::genesis();
        let genesis_digest = genesis.digest();
        let (marshal, marshal_mailbox, _) = MarshalActor::init(
            context.child("marshal"),
            finalizations_by_height,
            finalized_blocks,
            marshal::Config {
                provider,
                epocher: epocher.clone(),
                partition_prefix: cfg.partition_prefix.clone(),
                mailbox_size,
                view_retention: ViewDelta::new(
                    cfg.activity_timeout
                        .get()
                        .saturating_mul(SYNCER_ACTIVITY_TIMEOUT_MULTIPLIER),
                ),
                start: marshal::Start::Genesis(Digested::precomputed(genesis, genesis_digest)),
                prunable_items_per_section: PRUNABLE_ITEMS_PER_SECTION,
                replay_buffer: REPLAY_BUFFER,
                key_write_buffer: WRITE_BUFFER,
                value_write_buffer: WRITE_BUFFER,
                block_codec_config: Block::codec_config(cfg.block_size),
                max_repair: MAX_REPAIR,
                max_pending_acks: MAX_PENDING_ACKS,
                page_cache: page_cache.clone(),
                strategy: cfg.strategy.clone(),
            },
        )
        .await;

        // Create the application and, when an indexer is configured, a backfill
        // queue of finalized digests so block uploads can resume after
        // restarts.
        let handoffs = Handoffs::new(&scheme, cfg.elector.clone());
        let app_ctx = context.child("application");
        let mut app = Application::new(proposal_delay_ms, cfg.block_size)
            .with_handoffs(handoffs.clone())
            .with_metrics(&app_ctx);
        let (pusher, consumer) = if let Some(indexer) = cfg.indexer {
            let queue = queue::Queue::init(
                context.child("queue"),
                queue::Config {
                    partition: format!("{}-finalized-queue", cfg.partition_prefix),
                    items_per_section: QUEUE_ITEMS_PER_SECTION,
                    compression: None,
                    codec_config: (),
                    page_cache: page_cache.clone(),
                    write_buffer: WRITE_BUFFER,
                    replay_buffer: REPLAY_BUFFER,
                },
            )
            .await
            .expect("failed to initialize finalized queue");
            let (producer, pusher, consumer) = indexer::init(
                context.child("indexer"),
                indexer,
                marshal_mailbox.clone(),
                queue,
                mailbox_size,
                cfg.backfiller_max_active,
                cfg.backfiller_retry,
            );
            app = app.with_backfiller(producer);
            (Some(pusher), Some(consumer))
        } else {
            (None, None)
        };

        // Wrap the application in marshal
        let marshaled = Marshaled::<E, CS>::new(
            context.child("marshaled"),
            app.clone(),
            marshal_mailbox.clone(),
            epocher,
        );

        // Create the reporter.
        let reporter: Reporter<E, C, CS> =
            (handoffs, Reporters::from((pusher, marshaled.clone()))).into();

        // Create the consensus engine
        let consensus = Consensus::new(
            context.child("consensus"),
            simplex::Config {
                epoch: EPOCH,
                scheme,
                automaton: marshaled.clone(),
                relay: marshaled.clone(),
                reporter,
                track_historical_votes: false,
                partition: format!("{}-consensus", cfg.partition_prefix),
                mailbox_size,
                floor: simplex::Floor::Genesis(genesis_digest),
                leader_timeout: cfg.leader_timeout,
                certification_timeout: cfg.certification_timeout,
                timeout_retry: cfg.nullify_retry,
                fetch_timeout: cfg.fetch_timeout,
                fetch_retry_delay: FETCH_RETRY_DELAY,
                view_retention: cfg.activity_timeout,
                skip: simplex::SkipPolicy::Enabled {
                    timeout: cfg.skip_timeout,
                    budget: simplex::SkipBudget::Participants,
                },
                forward: simplex::ForwardPolicy::Disabled,
                replay_buffer: REPLAY_BUFFER,
                write_buffer: WRITE_BUFFER,
                blocker: cfg.blocker,
                page_cache,
                elector: cfg.elector,
                strategy: cfg.strategy,
            },
        );

        // Return the engine
        Self {
            context: ContextCell::new(context),

            buffer,
            buffer_mailbox,
            marshal,
            application: app,
            consensus,

            consumer,
        }
    }

    /// Start the [simplex::Engine].
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        mut self,
        pending: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        recovered: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        resolver: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        broadcast: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        marshal: (
            handler::Receiver<Digest>,
            impl TargetedResolver<
                Key = handler::Key<Digest>,
                Subscriber = handler::Annotation,
                PublicKey = PublicKey,
            >,
        ),
    ) -> Handle<()> {
        spawn_cell!(
            self.context,
            self.run(pending, recovered, resolver, broadcast, marshal)
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn run(
        self,
        pending: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        recovered: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        resolver: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        broadcast: (
            impl Sender<PublicKey = PublicKey>,
            impl Receiver<PublicKey = PublicKey>,
        ),
        marshal: (
            handler::Receiver<Digest>,
            impl TargetedResolver<
                Key = handler::Key<Digest>,
                Subscriber = handler::Annotation,
                PublicKey = PublicKey,
            >,
        ),
    ) {
        // Start the buffer
        let buffer_handle = self.buffer.start(broadcast);

        // Start marshal
        let marshal_handle = self
            .marshal
            .start(self.application, self.buffer_mailbox, marshal);

        // Start draining queued block uploads before consensus so recovered work
        // resumes immediately on startup.
        let consumer_handle = self.consumer.map(indexer::Consumer::start);

        // Start consensus
        //
        // We start the application prior to consensus to ensure we can handle enqueued events from consensus (otherwise
        // restart could block).
        let consensus_handle = self.consensus.start(pending, recovered, resolver);

        // Wait for any actor to finish
        let mut handles: Vec<Handle<()>> = vec![buffer_handle, marshal_handle, consensus_handle];
        if let Some(h) = consumer_handle {
            handles.push(h);
        }
        if let Err(e) = try_join_all(handles).await {
            error!(?e, "engine failed");
        } else {
            warn!("engine stopped");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alto_types::PrivateKey;
    use commonware_consensus::types::{Round, View};
    use commonware_cryptography::Signer;
    use commonware_utils::{ordered::Set, NZU32};

    #[test]
    fn rotating_elector_changes_leader_every_view() {
        let participants =
            Set::from_iter_dedup((0..4).map(|seed| PrivateKey::from_seed(seed).public_key()));
        let rotating = elector::Config::<alto_types::ConsensusScheme>::build(
            rotating_elector(),
            &participants,
        );
        let terms = elector::Elector::terms(&rotating);
        assert_eq!(terms.length(), TermLength::ONE);
        assert_eq!(terms.stall_timeout(), None);
        assert_eq!(terms.optimistic_views(), ViewDelta::zero());
        for view in 1..16 {
            let leader =
                |view| elector::Elector::elect(&rotating, Round::new(EPOCH, View::new(view)), ());
            assert_ne!(leader(view), leader(view + 1));
        }
    }

    #[test]
    fn stable_elector_configures_terms() {
        let term_length = NZU32!(9);
        let participants =
            Set::from_iter_dedup((0..4).map(|seed| PrivateKey::from_seed(seed).public_key()));
        let stable = elector::Config::<alto_types::ConsensusScheme>::build(
            stable_elector(term_length, 37),
            &participants,
        );
        let terms = elector::Elector::terms(&stable);
        assert_eq!(terms.length(), TermLength::new(term_length));
        assert_eq!(terms.stall_timeout(), Some(STABLE_LEADER_STALL_TIMEOUT));
        assert_eq!(terms.optimistic_views(), ViewDelta::new(37));
    }
}
