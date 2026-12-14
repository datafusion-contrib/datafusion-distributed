//! Decode ExecuteTask responses directly from HTTP/2 frames into aligned Arrow storage.
//!
//! Tonic first collects each gRPC message in its own buffer. Arrow IPC then has to copy the
//! record-batch body when that buffer does not meet Arrow's 64-byte alignment requirement. This
//! decoder parses the small FlightData prefix incrementally and writes the body into an Arrow
//! allocation as the HTTP/2 frames arrive, avoiding the second full-body copy.

use super::channel_resolver::BoxCloneSyncChannel;
use super::generated::worker as pb;
use arrow_flight::FlightData;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use datafusion::arrow::buffer::{Buffer, MutableBuffer};
use futures::stream::{self, BoxStream};
use futures::{Stream, StreamExt};
use http::HeaderMap;
use http::header::{CONTENT_TYPE, HeaderValue, TE};
use http_body_util::Full;
use prost::Message;
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};
use tonic::body::Body;
use tonic::codegen::Body as HttpBody;
use tonic::{Code, GrpcMethod, Request, Status};
use tower::{Service, ServiceExt};

const GRPC_HEADER_LEN: usize = 5;
const DATA_BODY_FIELD: u64 = 1000;

pub(super) async fn execute_task(
    channel: &mut BoxCloneSyncChannel,
    request: Request<pb::ExecuteTaskRequest>,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    let (metadata, mut extensions, message) = request.into_parts();
    extensions.insert(GrpcMethod::new("worker.WorkerService", "ExecuteTask"));
    let message_len = message.encoded_len();
    let message_len = u32::try_from(message_len)
        .map_err(|_| Status::out_of_range("ExecuteTask request is larger than 4 GiB"))?;

    let mut payload = BytesMut::with_capacity(GRPC_HEADER_LEN + message_len as usize);
    payload.put_u8(0);
    payload.put_u32(message_len);
    message
        .encode(&mut payload)
        .map_err(|err| Status::internal(err.to_string()))?;

    let mut request = http::Request::builder()
        .method(http::Method::POST)
        .uri("/worker.WorkerService/ExecuteTask")
        .version(http::Version::HTTP_2)
        .body(Body::new(Full::new(payload.freeze())))
        .map_err(|err| Status::internal(err.to_string()))?;
    *request.extensions_mut() = extensions;
    request.headers_mut().extend(metadata.into_headers());
    request
        .headers_mut()
        .insert(TE, HeaderValue::from_static("trailers"));
    request
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));

    let response = channel
        .ready()
        .await
        .map_err(|err| Status::unavailable(err.to_string()))?
        .call(request)
        .await
        .map_err(|err| Status::unavailable(err.to_string()))?;

    if let Some(status) = Status::from_header_map(response.headers()) {
        return if status.code() == Code::Ok {
            Ok(stream::empty().boxed())
        } else {
            Err(status)
        };
    }
    if !response.status().is_success() {
        return Err(Status::unknown(format!(
            "ExecuteTask returned HTTP status {}",
            response.status()
        )));
    }
    if let Some(encoding) = response.headers().get("grpc-encoding")
        && encoding != "identity"
    {
        return Err(Status::unimplemented(format!(
            "aligned Flight decoding does not support gRPC encoding {}",
            encoding.to_str().unwrap_or("<binary>")
        )));
    }

    Ok(FlightResponseStream {
        body: response.into_body(),
        decoder: GrpcFlightDecoder::default(),
        ready: VecDeque::new(),
        trailers: HeaderMap::new(),
        done: false,
    }
    .boxed())
}

struct FlightResponseStream {
    body: Body,
    decoder: GrpcFlightDecoder,
    ready: VecDeque<FlightData>,
    trailers: HeaderMap,
    done: bool,
}

impl Stream for FlightResponseStream {
    type Item = Result<FlightData, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(message) = self.ready.pop_front() {
                return Poll::Ready(Some(Ok(message)));
            }
            if self.done {
                return Poll::Ready(None);
            }

            let frame = match Pin::new(&mut self.body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(frame))) => frame,
                Poll::Ready(Some(Err(status))) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(status)));
                }
                Poll::Ready(None) => {
                    self.done = true;
                    let result =
                        self.decoder.finish().and_then(|()| {
                            match Status::from_header_map(&self.trailers) {
                                Some(status) if status.code() == Code::Ok => Ok(()),
                                Some(status) => Err(status),
                                None => Err(Status::unknown(
                                    "ExecuteTask response is missing grpc-status",
                                )),
                            }
                        });
                    return Poll::Ready(result.err().map(Err));
                }
            };

            if frame.is_data() {
                match self.decoder.push(frame.into_data().unwrap()) {
                    Ok(messages) => self.ready.extend(messages),
                    Err(status) => {
                        self.done = true;
                        return Poll::Ready(Some(Err(status)));
                    }
                }
            } else if frame.is_trailers() {
                self.trailers.extend(frame.into_trailers().unwrap());
            }
        }
    }
}

struct GrpcFlightDecoder {
    state: DecodeState,
}

enum DecodeState {
    Header {
        bytes: [u8; GRPC_HEADER_LEN],
        read: usize,
    },
    Message {
        remaining: usize,
        prefix: BytesMut,
        field: FieldState,
    },
    Body {
        remaining: usize,
        message: FlightData,
        body: MutableBuffer,
    },
}

enum FieldState {
    Key(Varint),
    Varint(Varint),
    Length { varint: Varint, body: bool },
    Bytes(usize),
}

#[derive(Default)]
struct Varint {
    value: u64,
    shift: u32,
    len: usize,
}

impl Varint {
    fn push(&mut self, byte: u8) -> Result<Option<(u64, usize)>, Status> {
        if self.shift == 63 && byte & 0x7e != 0 {
            return Err(Status::internal("invalid protobuf varint"));
        }
        self.value |= u64::from(byte & 0x7f) << self.shift;
        self.len += 1;
        if byte & 0x80 == 0 {
            return Ok(Some((self.value, self.len)));
        }
        if self.len == 10 {
            return Err(Status::internal("invalid protobuf varint"));
        }
        self.shift += 7;
        Ok(None)
    }
}

impl Default for GrpcFlightDecoder {
    fn default() -> Self {
        Self {
            state: DecodeState::Header {
                bytes: [0; GRPC_HEADER_LEN],
                read: 0,
            },
        }
    }
}

fn header_state() -> DecodeState {
    DecodeState::Header {
        bytes: [0; GRPC_HEADER_LEN],
        read: 0,
    }
}

impl GrpcFlightDecoder {
    fn push(&mut self, mut input: Bytes) -> Result<Vec<FlightData>, Status> {
        let mut output = Vec::new();
        while input.has_remaining()
            || matches!(self.state, DecodeState::Message { remaining: 0, .. })
        {
            match &mut self.state {
                DecodeState::Header { bytes, read } => {
                    let len = (GRPC_HEADER_LEN - *read).min(input.remaining());
                    input.copy_to_slice(&mut bytes[*read..*read + len]);
                    *read += len;
                    if *read != GRPC_HEADER_LEN {
                        continue;
                    }
                    let compressed = bytes[0];
                    if compressed != 0 {
                        return Err(Status::unimplemented(
                            "aligned Flight decoding does not support compressed gRPC messages",
                        ));
                    }
                    let len = u32::from_be_bytes(bytes[1..].try_into().unwrap()) as usize;
                    self.state = DecodeState::Message {
                        remaining: len,
                        prefix: BytesMut::new(),
                        field: FieldState::Key(Varint::default()),
                    };
                }
                DecodeState::Message {
                    remaining,
                    prefix,
                    field,
                } => {
                    if *remaining == 0 {
                        output.push(decode_prefix(std::mem::take(prefix))?);
                        self.state = header_state();
                        continue;
                    }

                    let byte = input.get_u8();
                    *remaining -= 1;
                    prefix.put_u8(byte);
                    match field {
                        FieldState::Key(varint) => {
                            if let Some((key, key_len)) = varint.push(byte)? {
                                let field_number = key >> 3;
                                let wire_type = key & 0x07;
                                if field_number == DATA_BODY_FIELD {
                                    if wire_type != 2 {
                                        return Err(Status::internal(
                                            "FlightData.data_body has a non-bytes wire type",
                                        ));
                                    }
                                    prefix.truncate(prefix.len() - key_len);
                                    *field = FieldState::Length {
                                        varint: Varint::default(),
                                        body: true,
                                    };
                                } else {
                                    *field = match wire_type {
                                        0 => FieldState::Varint(Varint::default()),
                                        1 => FieldState::Bytes(8),
                                        2 => FieldState::Length {
                                            varint: Varint::default(),
                                            body: false,
                                        },
                                        5 => FieldState::Bytes(4),
                                        _ => {
                                            return Err(Status::internal(format!(
                                                "unsupported FlightData protobuf wire type {wire_type}"
                                            )));
                                        }
                                    };
                                }
                            }
                        }
                        FieldState::Varint(varint) => {
                            if varint.push(byte)?.is_some() {
                                *field = FieldState::Key(Varint::default());
                            }
                        }
                        FieldState::Length { varint, body } => {
                            if let Some((len, len_bytes)) = varint.push(byte)? {
                                let len = usize::try_from(len).map_err(|_| {
                                    Status::out_of_range("FlightData field length exceeds usize")
                                })?;
                                if *body {
                                    prefix.truncate(prefix.len() - len_bytes);
                                    if len != *remaining {
                                        return Err(Status::internal(
                                            "FlightData.data_body is not the final protobuf field",
                                        ));
                                    }
                                    let message = decode_prefix(std::mem::take(prefix))?;
                                    if len == 0 {
                                        output.push(message);
                                        self.state = header_state();
                                    } else {
                                        self.state = DecodeState::Body {
                                            remaining: len,
                                            message,
                                            body: MutableBuffer::new(len),
                                        };
                                    }
                                } else {
                                    *field = if len == 0 {
                                        FieldState::Key(Varint::default())
                                    } else {
                                        FieldState::Bytes(len)
                                    };
                                }
                            }
                        }
                        FieldState::Bytes(bytes) => {
                            *bytes -= 1;
                            if *bytes == 0 {
                                *field = FieldState::Key(Varint::default());
                            }
                        }
                    }
                }
                DecodeState::Body {
                    remaining,
                    message,
                    body,
                } => {
                    let len = (*remaining).min(input.remaining());
                    body.extend_from_slice(&input[..len]);
                    input.advance(len);
                    *remaining -= len;
                    if *remaining == 0 {
                        let mut message = std::mem::take(message);
                        let body = std::mem::replace(body, MutableBuffer::new(0));
                        let body: Buffer = body.into();
                        debug_assert_eq!((body.as_ptr() as usize) % 64, 0);
                        message.data_body = Bytes::from_owner(body);
                        output.push(message);
                        self.state = header_state();
                    }
                }
            }
        }
        Ok(output)
    }

    fn finish(&self) -> Result<(), Status> {
        if matches!(self.state, DecodeState::Header { read: 0, .. }) {
            Ok(())
        } else {
            Err(Status::internal("truncated gRPC FlightData stream"))
        }
    }
}

fn decode_prefix(prefix: BytesMut) -> Result<FlightData, Status> {
    FlightData::decode(prefix.freeze()).map_err(|err| Status::internal(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grpc_frame(message: &FlightData) -> Bytes {
        let len = message.encoded_len();
        let mut frame = BytesMut::with_capacity(GRPC_HEADER_LEN + len);
        frame.put_u8(0);
        frame.put_u32(len as u32);
        message.encode(&mut frame).unwrap();
        frame.freeze()
    }

    #[test]
    fn decodes_body_into_aligned_storage() {
        let expected = FlightData {
            data_header: Bytes::from_static(b"header"),
            app_metadata: Bytes::from_static(b"metadata"),
            data_body: Bytes::from(vec![42; 4097]),
            ..Default::default()
        };
        let mut decoder = GrpcFlightDecoder::default();
        let actual = decoder.push(grpc_frame(&expected)).unwrap().remove(0);

        assert_eq!(actual, expected);
        assert_eq!((actual.data_body.as_ptr() as usize) % 64, 0);
        decoder.finish().unwrap();
    }

    #[test]
    fn decodes_multiple_messages_from_fragmented_frames() {
        let messages = [
            FlightData {
                data_header: Bytes::from_static(b"schema"),
                ..Default::default()
            },
            FlightData {
                data_header: Bytes::from_static(b"batch"),
                app_metadata: Bytes::from_static(b"partition"),
                data_body: Bytes::from(vec![7; 257]),
                ..Default::default()
            },
        ];
        let bytes = messages.iter().flat_map(grpc_frame).collect::<Bytes>();
        let mut decoder = GrpcFlightDecoder::default();
        let mut actual = Vec::new();
        for byte in bytes {
            actual.extend(decoder.push(Bytes::copy_from_slice(&[byte])).unwrap());
        }

        assert_eq!(actual, messages);
        assert_eq!((actual[1].data_body.as_ptr() as usize) % 64, 0);
        decoder.finish().unwrap();
    }

    #[test]
    fn completes_message_without_body_at_end_of_frame() {
        let expected = FlightData {
            data_header: Bytes::from_static(b"schema"),
            ..Default::default()
        };
        let mut decoder = GrpcFlightDecoder::default();

        assert_eq!(decoder.push(grpc_frame(&expected)).unwrap(), [expected]);
        decoder.finish().unwrap();
    }

    #[test]
    fn rejects_truncated_message() {
        let expected = FlightData {
            data_body: Bytes::from(vec![1; 1024]),
            ..Default::default()
        };
        let mut frame = grpc_frame(&expected);
        frame.truncate(frame.len() - 1);
        let mut decoder = GrpcFlightDecoder::default();

        assert!(decoder.push(frame).unwrap().is_empty());
        assert_eq!(
            decoder.finish().unwrap_err().message(),
            "truncated gRPC FlightData stream"
        );
    }

    #[test]
    fn rejects_compressed_grpc_message() {
        let mut frame = BytesMut::from(grpc_frame(&FlightData::default()).as_ref());
        frame[0] = 1;
        let mut decoder = GrpcFlightDecoder::default();

        assert_eq!(
            decoder.push(frame.freeze()).unwrap_err().code(),
            Code::Unimplemented
        );
    }
}
