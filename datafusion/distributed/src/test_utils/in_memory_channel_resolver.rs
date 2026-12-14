use crate::{
    ChannelResolver, DefaultSessionBuilder, DistributedExt, MappedWorkerSessionBuilderExt,
    SessionStateBuilderExt, Worker, WorkerChannel, WorkerQueryContext, WorkerResolver,
    WorkerSessionBuilder, grpc,
};
use async_trait::async_trait;
use datafusion::common::{DataFusionError, exec_datafusion_err};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::SessionContext;
use grpc::{EndpointExt, ServerExt};
use hyper_util::rt::TokioIo;
use std::sync::Arc;
use tonic::transport::{Endpoint, Server};
use url::Url;

const DUMMY_URL: &str = "http://localhost:50051";
const DUMMY_URL_PREFIX: &str = "http://url-";
const MAX_HEADER_LIST_BYTES: u32 = 1024 * 1024;

/// [ChannelResolver] implementation that returns gRPC clients backed by an in-memory
/// tokio duplex rather than a TCP connection.
#[derive(Clone)]
pub struct InMemoryChannelResolver {
    channel: grpc::BoxCloneSyncChannel,
}

impl InMemoryChannelResolver {
    /// Build an [InMemoryChannelResolver] with a custom [WorkerSessionBuilder].
    /// This allows you to inject your own DataFusion extensions in the in-memory worker
    /// spawned by this method.
    pub fn from_session_builder(
        builder: impl WorkerSessionBuilder + Send + Sync + 'static,
    ) -> Self {
        Self::from_configured_worker(builder, |worker| worker)
    }

    /// Build an [InMemoryChannelResolver] with a custom [WorkerSessionBuilder] and worker setup.
    pub fn from_configured_worker(
        builder: impl WorkerSessionBuilder + Send + Sync + 'static,
        configure_worker: impl Fn(Worker) -> Worker + Send + Sync + 'static,
    ) -> Self {
        let (client, server) = tokio::io::duplex(1024 * 1024);

        let mut client = Some(client);
        let channel = Endpoint::try_from(DUMMY_URL)
            .expect("Invalid dummy URL for building an endpoint. This should never happen")
            .with_distributed_datafusion_defaults()
            .connect_with_connector_lazy(tower::service_fn(move |_| {
                let client = client
                    .take()
                    .expect("Client taken twice. This should never happen");
                async move { Ok::<_, std::io::Error>(TokioIo::new(client)) }
            }));

        let this = Self {
            channel: grpc::BoxCloneSyncChannel::new(channel),
        };
        let this_clone = this.clone();

        let endpoint = Worker::from_session_builder(builder.map(move |builder| {
            let this = this.clone();
            Ok(builder.with_distributed_channel_resolver(this).build())
        }));
        let endpoint = configure_worker(endpoint);

        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            Server::builder()
                .with_distributed_datafusion_defaults()
                .http2_max_header_list_size(MAX_HEADER_LIST_BYTES)
                .add_service(endpoint.into_worker_server())
                .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server)))
                .await
        });

        this_clone
    }
}

impl Default for InMemoryChannelResolver {
    fn default() -> Self {
        Self::from_session_builder(DefaultSessionBuilder)
    }
}

#[async_trait]
impl ChannelResolver for InMemoryChannelResolver {
    async fn get_worker_client_for_url(
        &self,
        _: &url::Url,
    ) -> Result<Box<dyn WorkerChannel>, DataFusionError> {
        Ok(grpc::create_worker_client(self.channel.clone()))
    }
}

pub struct InMemoryWorkerResolver {
    n_workers: usize,
}

impl InMemoryWorkerResolver {
    pub fn new(n_workers: usize) -> Self {
        Self { n_workers }
    }
}

impl WorkerResolver for InMemoryWorkerResolver {
    fn get_urls(&self) -> Result<Vec<Url>, DataFusionError> {
        (0..self.n_workers)
            .map(|i| Url::parse(&format!("{}{}", DUMMY_URL_PREFIX, i)))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| DataFusionError::External(Box::new(err)))
    }
}

struct SharedSessionBuilder<B>(Arc<B>);

impl<B> Clone for SharedSessionBuilder<B> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

#[async_trait]
impl<B: WorkerSessionBuilder + Send + Sync> WorkerSessionBuilder for SharedSessionBuilder<B> {
    async fn build_session_state(
        &self,
        ctx: WorkerQueryContext,
    ) -> Result<SessionState, DataFusionError> {
        self.0.build_session_state(ctx).await
    }
}

/// [ChannelResolver] backed by one in-memory `tokio::io::duplex` gRPC worker per URL index
/// (`http://url-<i>`), avoiding both localhost TCP loopback contention and single-connection HTTP/2
/// multiplexing contention across workers.
#[derive(Clone)]
struct InMemoryClusterChannelResolver {
    channels: Arc<Vec<grpc::BoxCloneSyncChannel>>,
}

#[async_trait]
impl ChannelResolver for InMemoryClusterChannelResolver {
    async fn get_worker_client_for_url(
        &self,
        url: &Url,
    ) -> Result<Box<dyn WorkerChannel>, DataFusionError> {
        let idx = url
            .host_str()
            .and_then(|h| h.strip_prefix("url-"))
            .and_then(|s| s.parse::<usize>().ok())
            .ok_or_else(|| exec_datafusion_err!("Invalid in-memory worker URL: {url}"))?;
        let channel = self
            .channels
            .get(idx)
            .ok_or_else(|| exec_datafusion_err!("In-memory worker index {idx} out of range"))?;
        Ok(grpc::create_worker_client(channel.clone()))
    }
}

/// Creates a distributed session context backed by `num_workers` independent in-memory worker
/// services, each with its own `tokio::io::duplex` HTTP/2 connection. The set of produced worker
/// URLs is deterministic, taking the form `http://url-<i>`.
pub async fn start_in_memory_cluster(
    num_workers: usize,
    session_builder: impl WorkerSessionBuilder + Send + Sync + 'static,
) -> SessionContext {
    let mut channels = Vec::with_capacity(num_workers);
    let mut servers = Vec::with_capacity(num_workers);

    for i in 0..num_workers {
        let (client, server) = tokio::io::duplex(1024 * 1024);
        let mut client = Some(client);
        let channel = Endpoint::try_from(format!("{DUMMY_URL_PREFIX}{i}"))
            .expect("Invalid dummy URL for building an endpoint")
            .with_distributed_datafusion_defaults()
            .connect_with_connector_lazy(tower::service_fn(move |_| {
                let client = client.take().expect("Client taken twice");
                async move { Ok::<_, std::io::Error>(TokioIo::new(client)) }
            }));
        channels.push(grpc::BoxCloneSyncChannel::new(channel));
        servers.push(server);
    }

    let resolver = InMemoryClusterChannelResolver {
        channels: Arc::new(channels),
    };
    let shared_builder = SharedSessionBuilder(Arc::new(session_builder));

    for server in servers {
        let resolver_clone = resolver.clone();
        let builder = shared_builder.clone();
        let endpoint = Worker::from_session_builder(builder.map(move |builder| {
            let resolver = resolver_clone.clone();
            Ok(builder.with_distributed_channel_resolver(resolver).build())
        }));
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            Server::builder()
                .with_distributed_datafusion_defaults()
                .http2_max_header_list_size(MAX_HEADER_LIST_BYTES)
                .add_service(endpoint.into_worker_server())
                .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server)))
                .await
        });
    }

    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_distributed_planner()
        .with_distributed_worker_resolver(InMemoryWorkerResolver::new(num_workers))
        .with_distributed_channel_resolver(resolver)
        .build();
    SessionContext::from(state)
}
