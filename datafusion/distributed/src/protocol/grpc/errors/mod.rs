#![allow(clippy::upper_case_acronyms, clippy::vec_box)]

use arrow_flight::error::FlightError;
use datafusion::common::internal_datafusion_err;
use datafusion::error::DataFusionError;
use prost::Message;
use std::borrow::Borrow;

use super::errors::datafusion_error::DataFusionErrorProto;

mod arrow_error;
mod datafusion_error;
mod io_error;
mod objectstore_error;
mod parquet_error;
mod parser_error;
mod schema_error;
mod tonic_status;

/// Encodes a [DataFusionError] into a [tonic::Status] error. The produced error is suitable
/// to be sent over the wire and decoded by the receiving end, recovering the original
/// [DataFusionError] across a network boundary with [tonic_status_to_datafusion_error].
pub fn datafusion_error_to_tonic_status(err: impl Borrow<DataFusionError>) -> tonic::Status {
    let err = DataFusionErrorProto::from_datafusion_error(err.borrow());
    let err = err.encode_to_vec();

    tonic::Status::with_details(tonic::Code::Internal, "DataFusionError", err.into())
}

/// Decodes a [DataFusionError] from a [tonic::Status] error. If the provided [tonic::Status]
/// error was produced with [datafusion_error_to_tonic_status], this function will be able to
/// recover it even across a network boundary.
///
/// The provided [tonic::Status] error might also be something else, like an actual network
/// failure. This function returns `None` for those cases.
pub fn tonic_status_to_datafusion_error(
    status: impl Borrow<tonic::Status>,
) -> Option<DataFusionError> {
    let status = status.borrow();
    if status.code() != tonic::Code::Internal {
        return None;
    }

    if status.message() != "DataFusionError" {
        return None;
    }

    match DataFusionErrorProto::decode(status.details()) {
        Ok(err_proto) => Some(err_proto.to_datafusion_err()),
        Err(err) => Some(internal_datafusion_err!(
            "Cannot decode DataFusionError: {err}"
        )),
    }
}

/// Same as [tonic_status_to_datafusion_error] but suitable to be used in `.map_err` calls that
/// accept a [tonic::Status] error.
pub fn map_status_to_datafusion_error(err: tonic::Status) -> DataFusionError {
    tonic_status_to_datafusion_error(&err)
        .unwrap_or_else(|| DataFusionError::External(Box::new(err)))
}

/// Same as [tonic_status_to_datafusion_error] but suitable to be used in `.map_err` calls that
/// accept a [FlightError] error.
pub fn map_flight_to_datafusion_error(err: FlightError) -> DataFusionError {
    match err {
        FlightError::Tonic(status) => map_status_to_datafusion_error(*status),
        err => DataFusionError::External(Box::new(err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::Arc;
    use tonic::metadata::{MetadataMap, MetadataValue};
    use tonic::{Code, Status};

    #[test]
    fn external_status_roundtrip() {
        let mut metadata = MetadataMap::new();
        metadata.append("x-retry", "first".parse().unwrap());
        metadata.append("x-retry", "second".parse().unwrap());
        metadata.append_bin("x-context-bin", MetadataValue::from_bytes(b"\x00\xff"));
        metadata.append_bin("x-context-bin", MetadataValue::from_bytes(b"\x80\x01"));
        let status = Status::with_details_and_metadata(
            Code::Unavailable,
            "source unavailable: \u{2603}\nretry 50%",
            Bytes::from_static(b"\x00\xffdetails"),
            metadata,
        );
        // DataFusion can add context and share a worker failure before sending it.
        let original = DataFusionError::Shared(Arc::new(
            DataFusionError::External(Box::new(status.clone())).context("reading source"),
        ));

        let wire_status = datafusion_error_to_tonic_status(&original);
        let recovered = tonic_status_to_datafusion_error(wire_status).unwrap();
        let DataFusionError::External(external) = recovered.find_root() else {
            panic!("Expected an external error, got {recovered:?}");
        };
        let recovered_status = external
            .downcast_ref::<Status>()
            .expect("the external error must retain its tonic::Status type");

        assert_eq!(recovered_status.code(), status.code());
        assert_eq!(recovered_status.message(), status.message());
        assert_eq!(recovered_status.details(), status.details());
        assert_eq!(
            recovered_status.metadata().clone().into_headers(),
            status.metadata().clone().into_headers()
        );
        assert_eq!(recovered.to_string(), original.to_string());
    }

    #[test]
    fn external_status_legacy_wire_compatibility() {
        // The external-error representation understood by older peers.
        #[derive(Clone, PartialEq, Message)]
        struct LegacyExternalErrorProto {
            #[prost(string, tag = "14")]
            message: String,
        }

        let status = Status::unavailable("source unavailable");
        let original = DataFusionError::External(Box::new(status.clone()));
        let encoded = datafusion_error_to_tonic_status(&original);
        let legacy = LegacyExternalErrorProto::decode(encoded.details()).unwrap();
        assert_eq!(legacy.message, status.to_string());

        let legacy_status = Status::with_details(
            Code::Internal,
            "DataFusionError",
            legacy.encode_to_vec().into(),
        );
        let recovered = tonic_status_to_datafusion_error(legacy_status).unwrap();
        let DataFusionError::External(external) = &recovered else {
            panic!("Expected an external error, got {recovered:?}");
        };
        assert!(external.downcast_ref::<Status>().is_none());
        assert_eq!(recovered.to_string(), original.to_string());
    }
}
