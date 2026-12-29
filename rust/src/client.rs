use crate::cloudevents::{CloudEventsOptions, CloudEventsPublisher};
use crate::errors::SdkError;
use crate::ingest::IngestClient;
use crate::request::RequestClient;
use crate::types::ClientConfig;

/// Top-level server-side Medallion client bound to one immutable workspace.
#[derive(Debug, Clone)]
pub struct MedallionClient {
    ingest: IngestClient,
}

impl MedallionClient {
    pub fn new(config: ClientConfig) -> Result<Self, SdkError> {
        let requests = RequestClient::new(config)?;
        Ok(Self {
            ingest: IngestClient::new(requests),
        })
    }

    pub fn ingest(&self) -> &IngestClient {
        &self.ingest
    }

    pub fn cloudevents(
        &self,
        options: CloudEventsOptions,
    ) -> Result<CloudEventsPublisher, SdkError> {
        CloudEventsPublisher::new(self.ingest.clone(), options)
    }
}
