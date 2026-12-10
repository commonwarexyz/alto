use alto_chain::{engine, transport::Transport, Config, Leader, Peers, LEADER_TIMEOUT};
use alto_types::{
    host_name, identity_from_registrations, ConsensusScheme, PrivateKey, PublicKey, Registration,
    Scheme, TreeSeed, EPOCH, MAX_SLOTS, NAMESPACE,
};
use clap::{Arg, Command};
use commonware_codec::{varint::UInt, DecodeExt, EncodeSize};
use commonware_consensus::{simplex::marshal, types::ViewDelta};
use commonware_cryptography::Signer;
use commonware_deployer::aws::Hosts;
use commonware_formatting::from_hex;
use commonware_p2p::{
    authenticated::{discovery as authenticated, peer_set_limit},
    Ingress, Manager,
};
use commonware_parallel::{rayon::ThreadPoolBuilder, Rayon};
use commonware_runtime::{tokio, Runner, Supervisor as _};
use commonware_utils::{ordered::Set, union_unique, NZDuration, NZUsize};
use futures::future::try_join_all;
use governor::Quota;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    num::NonZeroU32,
    path::PathBuf,
    str::FromStr,
    time::{Duration, Instant},
};
use tracing::{error, info, Level};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const PENDING_CHANNEL: u64 = 0;
const RECOVERED_CHANNEL: u64 = 1;
const RESOLVER_CHANNEL: u64 = 2;
const BROADCASTER_CHANNEL: u64 = 3;
const MARSHAL_CHANNEL: u64 = 4;

// Per-peer message quotas: votes, certificates, and resolver traffic use the base quota, while
// the channels that carry blocks (broadcast and marshal backfill) get a higher one.
const BASE_CHANNEL_QUOTA_PER_SECOND: u32 = 1_500;
const BLOCK_CHANNEL_QUOTA_PER_SECOND: u32 = 3_000;

const CERTIFICATION_TIMEOUT: Duration = Duration::from_secs(2);
const NULLIFY_RETRY: Duration = Duration::from_secs(10);
const ACTIVITY_TIMEOUT: ViewDelta = ViewDelta::new(256);
const SKIP_TIMEOUT: Duration = Duration::from_secs(11);
const FETCH_TIMEOUT: Duration = Duration::from_secs(2);
const MARSHAL_RESOLVER_TIMEOUT: Duration = Duration::from_secs(10);
const BASE_MAX_MESSAGE_SIZE: u32 = 1024 * 1024;
const BLOCKS_FREEZER_TABLE_INITIAL_SIZE: u32 = 2u32.pow(21); // 100MB
const FINALIZED_FREEZER_TABLE_INITIAL_SIZE: u32 = 2u32.pow(21); // 100MB

fn configured_max_message_size(block_size: u32) -> u32 {
    // Block data contributes its bytes and the codec's variable-length prefix to each message.
    // The total must remain within the authenticated transport payload limit.
    let size = u64::from(BASE_MAX_MESSAGE_SIZE)
        + u64::from(block_size)
        + UInt(block_size).encode_size() as u64;
    u32::try_from(size)
        .ok()
        .filter(|size| *size <= authenticated::max_size::<Transport>())
        .expect("block size exceeds authenticated transport maximum")
}

fn resolve_named_http_url(url: &str, hosts: &HashMap<String, IpAddr>) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    if !matches!(scheme, "http" | "https") {
        return url.to_string();
    }

    let (authority, suffix) = match rest.split_once('/') {
        Some((authority, suffix)) => (authority, format!("/{suffix}")),
        None => (rest, String::new()),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    let Some(ip) = hosts.get(host) else {
        return url.to_string();
    };

    match port {
        Some(port) => format!("{scheme}://{ip}:{port}{suffix}"),
        None => format!("{scheme}://{ip}{suffix}"),
    }
}

fn main() {
    // Parse arguments
    let matches = Command::new("validator")
        .about("Validator for an alto chain.")
        .arg(Arg::new("hosts").long("hosts").required(false))
        .arg(Arg::new("peers").long("peers").required(false))
        .arg(Arg::new("config").long("config").required(true))
        .get_matches();

    // Load ip file
    let hosts_file = matches.get_one::<String>("hosts");
    let peers_file = matches.get_one::<String>("peers");
    assert!(
        hosts_file.is_some() || peers_file.is_some(),
        "Either --hosts or --peers must be provided"
    );

    // Load config
    let config_file = matches.get_one::<String>("config").unwrap();
    let config_file = std::fs::read_to_string(config_file).expect("Could not read config file");
    let mut config: Config =
        serde_yaml::from_str(&config_file).expect("Could not parse config file");
    let max_message_size = configured_max_message_size(config.block_size);
    let key = from_hex(&config.private_key).expect("Could not parse private key");
    let signer = PrivateKey::decode(key).expect("Private key is invalid");
    let public_key = signer.public_key();
    let name = host_name(&public_key);

    // Decode the vote tree seed; the sliding tree is reconstructed from our registered roots below.
    let tree_seed = from_hex(&config.tree_seed).expect("Could not parse tree seed");
    let tree_seed = TreeSeed::from_bytes(&tree_seed).expect("Tree seed is invalid");

    // Initialize runtime
    let cfg = tokio::Config::default()
        .with_tcp_nodelay(Some(true))
        .with_worker_threads(config.worker_threads)
        .with_max_blocking_threads(config.blocking_threads)
        .with_storage_directory(PathBuf::from(&config.directory))
        .with_catch_panics(false);
    let executor = tokio::Runner::new(cfg);

    // Start runtime
    executor.start(|context| async move {
        let log_level = Level::from_str(&config.log_level).expect("Invalid log level");

        // Resolve deployed host names for peer discovery and indexer uploads.
        let hosts = hosts_file.map(|hosts_file| {
            let hosts_file =
                std::fs::read_to_string(hosts_file).expect("Could not read hosts file");
            serde_yaml::from_str::<Hosts>(&hosts_file).expect("Could not parse hosts file")
        });
        let hosts_by_name: Option<HashMap<String, IpAddr>> = hosts.as_ref().map(|hosts| {
            hosts
                .hosts
                .iter()
                .map(|host| (host.name.clone(), host.ip))
                .collect()
        });
        if let (Some(hosts_by_name), Some(indexer_url)) =
            (hosts_by_name.as_ref(), config.indexer.as_deref())
        {
            config.indexer = Some(resolve_named_http_url(indexer_url, hosts_by_name));
        }

        // Export enabled traces to the deployer's monitoring collector on port 4318.
        // The deployer allows OTLP traffic from binary hosts to the collector.
        let traces_sample_rate = config.traces_sample_probability();
        let traces = hosts
            .as_ref()
            .filter(|_| !traces_sample_rate.is_zero())
            .map(|hosts| tokio::tracing::Config {
                endpoint: format!("http://{}:4318/v1/traces", hosts.monitoring.private),
                name: name.clone(),
                rate: traces_sample_rate,
            });
        tokio::telemetry::init(
            context.child("telemetry"),
            tokio::telemetry::Logs {
                level: log_level,
                // If we are using `commonware-deployer`, we should use structured logging.
                json: hosts_file.is_some(),
            },
            Some(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                config.metrics_port,
            )),
            traces,
        );

        // Load peers
        let (ip, peers, bootstrappers) = if let Some(hosts_by_name) = hosts_by_name {
            let peers: HashMap<PublicKey, IpAddr> = config
                .allowed_peers
                .iter()
                .map(|peer| {
                    let key = from_hex(peer).expect("Could not parse peer key");
                    let key = PublicKey::decode(key).expect("Peer key is invalid");
                    let ip = hosts_by_name
                        .get(&host_name(&key))
                        .expect("Could not find peer in hosts file");
                    (key, *ip)
                })
                .collect();

            let peer_keys = peers.keys().cloned().collect::<Vec<_>>();
            let mut bootstrappers = Vec::new();
            for bootstrapper in &config.bootstrappers {
                let key = from_hex(bootstrapper).expect("Could not parse bootstrapper key");
                let key = PublicKey::decode(key).expect("Bootstrapper key is invalid");
                let ip = peers.get(&key).expect("Could not find bootstrapper in IPs");
                let bootstrapper_socket = format!("{}:{}", ip, config.port);
                let bootstrapper_socket = SocketAddr::from_str(&bootstrapper_socket)
                    .expect("Could not parse bootstrapper socket");
                bootstrappers.push((key, Ingress::Socket(bootstrapper_socket)));
            }
            let ip = peers.get(&public_key).expect("Could not find self in IPs");
            (*ip, peer_keys, bootstrappers)
        } else {
            let peers_file = std::fs::read_to_string(peers_file.unwrap()).unwrap();
            let peers: Peers =
                serde_yaml::from_str(&peers_file).expect("Could not parse peers file");
            let peers: HashMap<PublicKey, SocketAddr> = peers
                .addresses
                .into_iter()
                .map(|peer| {
                    let key = from_hex(&peer.0).expect("Could not parse peer key");
                    let key = PublicKey::decode(key).expect("Peer key is invalid");
                    (key, peer.1)
                })
                .collect();

            let peer_keys = peers.keys().cloned().collect::<Vec<_>>();
            let mut bootstrappers = Vec::new();
            for bootstrapper in &config.bootstrappers {
                let key = from_hex(bootstrapper).expect("Could not parse bootstrapper key");
                let key = PublicKey::decode(key).expect("Bootstrapper key is invalid");
                let socket = peers.get(&key).expect("Could not find bootstrapper in IPs");
                bootstrappers.push((key, Ingress::Socket(*socket)));
            }
            let ip = peers
                .get(&public_key)
                .expect("Could not find self in IPs")
                .ip();
            (ip, peer_keys, bootstrappers)
        };
        info!(peers = peers.len(), "loaded peers");

        info!(%name, ?ip, port = config.port, "loaded config");

        // Build the network identity from every participant's registered vote tree roots.
        assert_eq!(
            config.allowed_peers.len(),
            config.registrations.len(),
            "every allowed peer must have a registration"
        );
        let registrations =
            config
                .allowed_peers
                .iter()
                .zip(&config.registrations)
                .map(|(key, registration)| {
                    let key = from_hex(key).expect("Could not parse peer key");
                    let key = PublicKey::decode(key).expect("Peer key is invalid");
                    let registration =
                        from_hex(registration).expect("Could not parse registration");
                    let registration =
                        Registration::decode(registration).expect("Registration is invalid");
                    (key, registration)
                });
        let identity = identity_from_registrations(registrations)
            .expect("registrations must be signed by their peers for this epoch");
        let own_roots = identity
            .get_value(&public_key)
            .expect("validator public key missing from registrations")
            .clone();
        let start = Instant::now();
        let tree = tree_seed
            .from_roots(own_roots)
            .expect("vote tree seed does not match this validator's registration");
        let tree_build = start.elapsed();
        info!(elapsed = ?tree_build, max_slots = MAX_SLOTS, "initialized sliding vote tree");

        // Configure network
        let p2p_namespace = union_unique(NAMESPACE, b"_P2P");
        let max_peers_per_set = peer_set_limit(&peers, &public_key);
        let handshake = Transport::new(signer.clone());
        let mut p2p_cfg = if config.local {
            authenticated::Config::local(
                handshake,
                &p2p_namespace,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), config.port),
                SocketAddr::new(ip, config.port),
                bootstrappers,
                max_peers_per_set,
                max_message_size,
                NZUsize!(config.mailbox_size),
            )
        } else {
            authenticated::Config::recommended(
                handshake,
                &p2p_namespace,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), config.port),
                SocketAddr::new(ip, config.port),
                bootstrappers,
                max_peers_per_set,
                max_message_size,
                NZUsize!(config.mailbox_size),
            )
        };
        p2p_cfg.tracked_peer_sets = NZUsize!(1);

        // Start p2p
        let (mut network, mut oracle) =
            authenticated::Network::new(context.child("network"), p2p_cfg);

        // Provide authorized peers
        let participants: Set<PublicKey> = Set::from_iter_dedup(peers.clone());
        assert_eq!(
            &participants,
            identity.keys(),
            "peers must match the registered participants"
        );
        oracle.track(EPOCH.get(), participants.clone());

        // Register pending channel
        let pending_limit =
            Quota::per_second(NonZeroU32::new(BASE_CHANNEL_QUOTA_PER_SECOND).unwrap());
        let pending = network.register(PENDING_CHANNEL, pending_limit);

        // Register recovered channel
        let recovered_limit =
            Quota::per_second(NonZeroU32::new(BASE_CHANNEL_QUOTA_PER_SECOND).unwrap());
        let recovered = network.register(RECOVERED_CHANNEL, recovered_limit);

        // Register resolver channel
        let resolver_limit =
            Quota::per_second(NonZeroU32::new(BASE_CHANNEL_QUOTA_PER_SECOND).unwrap());
        let resolver = network.register(RESOLVER_CHANNEL, resolver_limit);

        // Register broadcast channel
        let broadcaster_limit =
            Quota::per_second(NonZeroU32::new(BLOCK_CHANNEL_QUOTA_PER_SECOND).unwrap());
        let broadcaster = network.register(BROADCASTER_CHANNEL, broadcaster_limit);

        // Register marshal channel
        let marshal_quota =
            Quota::per_second(NonZeroU32::new(BLOCK_CHANNEL_QUOTA_PER_SECOND).unwrap());
        let marshal = network.register(MARSHAL_CHANNEL, marshal_quota);

        // Create network
        let p2p = network.start();

        let strategy =
            Rayon::new(ThreadPoolBuilder::new(NZUsize!(config.signature_threads))).unwrap();

        let marshal_resolver_cfg = marshal::resolver::p2p::Config {
            public_key: public_key.clone(),
            peer_provider: oracle.clone(),
            blocker: oracle.clone(),
            mailbox_size: NZUsize!(config.mailbox_size),
            fetch_timeout: NZDuration!(MARSHAL_RESOLVER_TIMEOUT),
            fetch_retry_delay: Duration::from_millis(100),
            priority_requests: false,
            priority_responses: false,
        };
        let marshal_resolver = marshal::resolver::p2p::init(
            context.child("marshal_resolver"),
            marshal_resolver_cfg,
            marshal,
        );

        // Each validator signs votes with its vote tree, and the indexer client verifies
        // certificates against the same registered roots.
        let scheme = ConsensusScheme::signer(NAMESPACE, identity.clone(), tree)
            .expect("failed to create consensus scheme");
        let indexer = config.indexer.as_deref().map(|indexer_url| {
            alto_client::ClientBuilder::new(
                indexer_url,
                ConsensusScheme::certificate_verifier(NAMESPACE, identity),
                strategy.clone(),
            )
            .build()
        });
        let leader = config.leader;
        let elector = match leader {
            Leader::Rotating { .. } => engine::rotating_elector(),
            Leader::Stable {
                term_length,
                optimistic_views,
                ..
            } => engine::stable_elector(term_length, optimistic_views),
        };
        let engine_cfg = engine::Config {
            blocker: oracle.clone(),
            provider: oracle.clone(),
            partition_prefix: "engine".to_string(),
            blocks_freezer_table_initial_size: BLOCKS_FREEZER_TABLE_INITIAL_SIZE,
            finalized_freezer_table_initial_size: FINALIZED_FREEZER_TABLE_INITIAL_SIZE,
            me: public_key.clone(),
            scheme,
            elector,
            mailbox_size: config.mailbox_size,
            deque_size: config.deque_size,
            block_size: config.block_size,
            proposal_delay_ms: leader.delay_ms(),
            leader_timeout: LEADER_TIMEOUT,
            certification_timeout: CERTIFICATION_TIMEOUT,
            nullify_retry: NULLIFY_RETRY,
            activity_timeout: ACTIVITY_TIMEOUT,
            skip_timeout: SKIP_TIMEOUT,
            fetch_timeout: NZDuration!(FETCH_TIMEOUT),
            backfiller_max_active: config.backfiller_max_active,
            backfiller_retry: Duration::from_millis(config.backfiller_retry_ms),
            indexer,
            strategy,
        };
        let engine = engine::Engine::new(context.child("engine"), engine_cfg)
            .await
            .start(pending, recovered, resolver, broadcaster, marshal_resolver);

        // Wait for any task to error
        if let Err(e) = try_join_all(vec![p2p, engine]).await {
            error!(?e, "task failed");
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_message_size_includes_block_data() {
        assert_eq!(configured_max_message_size(0), BASE_MAX_MESSAGE_SIZE + 1);
        assert_eq!(
            configured_max_message_size(2 * 1024 * 1024),
            BASE_MAX_MESSAGE_SIZE + 2 * 1024 * 1024 + 4
        );
    }

    #[test]
    #[should_panic(expected = "block size exceeds authenticated transport maximum")]
    fn max_message_size_rejects_unsupported_block_size() {
        configured_max_message_size(u32::MAX);
    }

    #[test]
    fn named_http_url_resolves_deployed_indexer() {
        let hosts = HashMap::from([(
            "indexer".to_string(),
            "203.0.113.7".parse::<IpAddr>().unwrap(),
        )]);

        assert_eq!(
            resolve_named_http_url("http://indexer:8080/consensus", &hosts),
            "http://203.0.113.7:8080/consensus"
        );
        assert_eq!(
            resolve_named_http_url("https://external.example.com", &hosts),
            "https://external.example.com"
        );
    }
}
