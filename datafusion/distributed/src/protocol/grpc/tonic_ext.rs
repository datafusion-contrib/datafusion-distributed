use tonic::transport::{Endpoint, Server};

/// Every partition is read over its own HTTP/2 stream, and data that arrived but was not read
/// yet counts against the connection window too. With a connection window as large as HTTP/2
/// allows, partitions left unread only hold their own stream window, and cannot starve a sibling
/// partition that a query waits for.
const MAX_CONNECTION_WINDOW_SIZE: u32 = i32::MAX as u32;

/// Applies the settings Distributed DataFusion needs on a Tonic client [Endpoint] that connects
/// to a worker.
///
/// [DefaultChannelResolver](super::DefaultChannelResolver) already applies them. A custom
/// [ChannelResolver](crate::ChannelResolver) that builds its own Tonic channels should call
/// [EndpointExt::with_distributed_datafusion_defaults] on every [Endpoint] it builds:
///
/// ```rust
/// # use tonic::transport::Endpoint;
/// # use datafusion_distributed::grpc::EndpointExt;
/// let endpoint = Endpoint::from_static("http://localhost:50051")
///     .with_distributed_datafusion_defaults();
/// ```
pub trait EndpointExt {
    /// Sets the HTTP/2 connection window to its maximum, so that partitions a query leaves unread
    /// do not stop the partitions it waits for.
    fn with_distributed_datafusion_defaults(self) -> Self;
}

impl EndpointExt for Endpoint {
    fn with_distributed_datafusion_defaults(self) -> Self {
        self.initial_connection_window_size(MAX_CONNECTION_WINDOW_SIZE)
    }
}

/// Applies the settings Distributed DataFusion needs on a Tonic [Server] that serves a
/// [Worker](crate::Worker):
///
/// ```rust
/// # use tonic::transport::Server;
/// # use datafusion_distributed::grpc::ServerExt;
/// let server = Server::builder().with_distributed_datafusion_defaults();
/// ```
pub trait ServerExt {
    /// Lifts the limit on concurrent HTTP/2 streams per connection. A consumer task opens one
    /// stream per partition it reads from a worker, all over one connection, and a query may
    /// wait on every one of them at once (a sort-preserving merge waits for the first batch of
    /// each). Streams over the limit would be queued behind ones that never finish, and the
    /// query would hang.
    fn with_distributed_datafusion_defaults(self) -> Self;
}

impl<L> ServerExt for Server<L> {
    fn with_distributed_datafusion_defaults(self) -> Self {
        self.max_concurrent_streams(None)
    }
}
