use tonic::transport::{Endpoint, Server};

/// Every partition is read over its own HTTP/2 stream, and data that arrived but was not read
/// yet counts against the connection window too. With a connection window as large as HTTP/2
/// allows, partitions left unread only hold their own stream window, and cannot starve a sibling
/// partition that a query waits for.
const MAX_CONNECTION_WINDOW_SIZE: u32 = i32::MAX as u32;

/// A cancelled query resets one stream per partition it reads from a worker, all at once, and
/// h2's default of 20 is far below that. The limit stays finite because it is h2's guard against
/// HTTP/2 rapid-reset attacks: it caps how many reset streams can wait in the accept queue.
const MAX_PENDING_ACCEPT_RESET_STREAMS: usize = 4096;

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
    ///
    /// Also lifts the limit on locally reset streams. A query that finishes early (e.g. a
    /// `LIMIT`) drops every partition stream it still reads at once, and DATA frames already in
    /// flight for them count against that limit; once it is exhausted the shared connection is
    /// closed, failing every other query on it. Workers are trusted peers, so the limit, which
    /// guards against a misbehaving one, does not apply.
    fn with_distributed_datafusion_defaults(self) -> Self;
}

impl EndpointExt for Endpoint {
    fn with_distributed_datafusion_defaults(self) -> Self {
        self.initial_connection_window_size(MAX_CONNECTION_WINDOW_SIZE)
            // An adaptive window replaces the connection window set above with HTTP/2's 64 KiB
            // default, so it must stay off even if the caller enabled it.
            .http2_adaptive_window(false)
            .http2_max_local_error_reset_streams(None)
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
    ///
    /// Also raises the limit on streams the client resets before the server accepts them. A
    /// query cancelled right after it started resets one stream per partition at once, and
    /// past that limit the server closes the connection, failing every other query on it.
    fn with_distributed_datafusion_defaults(self) -> Self;
}

impl<L> ServerExt for Server<L> {
    fn with_distributed_datafusion_defaults(self) -> Self {
        self.max_concurrent_streams(None)
            .http2_max_pending_accept_reset_streams(Some(MAX_PENDING_ACCEPT_RESET_STREAMS))
    }
}
