use datafusion::common::exec_datafusion_err;
use datafusion::error::DataFusionError;
use futures::{FutureExt, Stream, StreamExt};
use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;

/// Runs `fut` to completion, turning a panic raised while polling it into an error.
///
/// A task that forwards a stream through a channel drops its sender while unwinding from a
/// panic, which the reader cannot tell apart from a clean end of stream. Such tasks run their
/// forwarding loop through this function, so they can send the panic downstream as an error.
pub(crate) async fn catch_panic<F: Future>(fut: F) -> Result<F::Output, DataFusionError> {
    // Asserting unwind safety is sound because a panicked future is never polled again: the
    // caller only reports the panic and then drops it.
    AssertUnwindSafe(fut)
        .catch_unwind()
        .await
        .map_err(|payload| exec_datafusion_err!("Task panicked: {}", panic_message(&*payload)))
}

/// Yields the items of `stream`, turning a panic raised while polling it into a final error item.
///
/// For streams that are polled directly by the caller rather than through a forwarding task, so
/// that a panic fails the query with the same error as one caught by [catch_panic].
pub(crate) fn catch_panic_stream<S, T>(stream: S) -> impl Stream<Item = Result<T, DataFusionError>>
where
    S: Stream<Item = Result<T, DataFusionError>> + Unpin,
{
    futures::stream::unfold(Some(stream), |stream| async move {
        let mut stream = stream?;
        match catch_panic(stream.next()).await {
            Ok(item) => item.map(|item| (item, Some(stream))),
            // A panicked stream must not be polled again, so it is dropped here.
            Err(err) => Some((Err(err), None)),
        }
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
    if let Some(message) = payload.downcast_ref::<&str>() {
        message
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message
    } else {
        "non-string panic payload"
    }
}

#[cfg(test)]
mod tests {
    use super::catch_panic;
    use std::panic::panic_any;

    #[tokio::test]
    async fn reports_formatted_panic_message() {
        let id = 3;
        let err = catch_panic(async move { panic!("boom on {id}") })
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "Execution error: Task panicked: boom on 3");
    }

    #[tokio::test]
    async fn reports_non_string_panic_payload() {
        let err = catch_panic(async { panic_any(42) }).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "Execution error: Task panicked: non-string panic payload"
        );
    }
}
