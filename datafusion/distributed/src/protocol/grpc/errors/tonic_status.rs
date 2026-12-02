use datafusion::common::{Result, internal_datafusion_err};
use http::{HeaderMap, HeaderName, HeaderValue};
use tonic::metadata::MetadataMap;
use tonic::{Code, Status};

#[derive(Clone, PartialEq, prost::Message)]
pub struct TonicStatusProto {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(bytes = "vec", tag = "3")]
    details: Vec<u8>,
    #[prost(message, repeated, tag = "4")]
    metadata: Vec<MetadataEntryProto>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct MetadataEntryProto {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

impl TonicStatusProto {
    pub fn from_status(status: &Status) -> Self {
        Self {
            code: status.code() as i32,
            message: status.message().to_string(),
            details: status.details().to_vec(),
            // A repeated field preserves multiple values for the same metadata key.
            // Header bytes also preserve tonic's encoding of binary metadata.
            metadata: status
                .metadata()
                .clone()
                .into_headers()
                .iter()
                .map(|(name, value)| MetadataEntryProto {
                    name: name.to_string(),
                    value: value.as_bytes().to_vec(),
                })
                .collect(),
        }
    }

    pub fn to_status(&self) -> Result<Status> {
        let mut headers = HeaderMap::new();
        for entry in &self.metadata {
            let name = HeaderName::from_bytes(entry.name.as_bytes()).map_err(|err| {
                internal_datafusion_err!("Invalid gRPC status metadata name: {err}")
            })?;
            let value = HeaderValue::from_bytes(&entry.value).map_err(|err| {
                internal_datafusion_err!("Invalid gRPC status metadata value: {err}")
            })?;
            headers.append(name, value);
        }
        Ok(Status::with_details_and_metadata(
            Code::from_i32(self.code),
            self.message.clone(),
            self.details.clone().into(),
            MetadataMap::from_headers(headers),
        ))
    }

    pub fn legacy_message(&self) -> String {
        match self.to_status() {
            Ok(status) => status.to_string(),
            Err(err) => err.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::DataFusionError;

    #[test]
    fn malformed_metadata_returns_error() {
        let mut proto = TonicStatusProto::from_status(&Status::unavailable("source unavailable"));
        proto.metadata.push(MetadataEntryProto {
            name: "invalid name".to_string(),
            value: b"value".to_vec(),
        });
        assert!(matches!(
            proto.to_status(),
            Err(DataFusionError::Internal(_))
        ));

        proto.metadata[0].name = "x-context".to_string();
        proto.metadata[0].value = b"invalid\nvalue".to_vec();
        assert!(matches!(
            proto.to_status(),
            Err(DataFusionError::Internal(_))
        ));
    }
}
