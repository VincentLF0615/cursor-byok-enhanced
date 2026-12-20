//! Records Cursor request traces without blocking request or runtime paths.

mod event;
mod worker;

use std::sync::{
    atomic::{AtomicBool, AtomicU8, Ordering},
    Arc,
};

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::store::{BlobId, Store};

use event::{TraceEvent, TRACE_DISABLED, TRACE_UNKNOWN};

const TRACE_QUEUE_CAPACITY: usize = 512;

#[derive(Clone)]
pub struct CursorTraceService {
    sender: Option<mpsc::Sender<TraceEvent>>,
}

impl CursorTraceService {
    pub fn new(store: Store) -> Self {
        if store.is_lite() {
            // Lite mode writes no trace rows: skip the worker and channel so
            // request paths never allocate trace events.
            return Self { sender: None };
        }
        let (sender, receiver) = mpsc::channel(TRACE_QUEUE_CAPACITY);
        tokio::spawn(worker::run(store, receiver));
        Self {
            sender: Some(sender),
        }
    }

    pub fn recorder(&self, request_id: &str) -> CursorTraceRecorder {
        let activation = if self.sender.is_some() {
            TRACE_UNKNOWN
        } else {
            TRACE_DISABLED
        };
        CursorTraceRecorder {
            request_id: Arc::from(request_id),
            sender: self.sender.clone(),
            finished: Arc::new(AtomicBool::new(false)),
            activation: Arc::new(AtomicU8::new(activation)),
        }
    }
}

#[derive(Clone)]
pub struct CursorTraceRecorder {
    request_id: Arc<str>,
    sender: Option<mpsc::Sender<TraceEvent>>,
    finished: Arc<AtomicBool>,
    activation: Arc<AtomicU8>,
}

impl CursorTraceRecorder {
    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    /// True when this recorder can never persist anything: either the service
    /// is disabled (lite mode) or the trace worker already answered that
    /// detailed logging is off. Callers use this to skip building payloads.
    pub fn is_disabled(&self) -> bool {
        self.sender.is_none() || self.activation.load(Ordering::Acquire) == TRACE_DISABLED
    }

    pub fn begin(&self, conversation_id: Option<&str>, route: &str, model_id: Option<&str>) {
        if self.is_disabled() {
            return;
        }
        self.send_control(TraceEvent::Begin {
            request_id: self.request_id.to_string(),
            activation: self.activation.clone(),
            conversation_id: conversation_id.map(str::to_owned),
            route: route.to_owned(),
            model_id: model_id.map(str::to_owned),
        });
    }

    pub fn resume(&self) {
        if self.is_disabled() {
            return;
        }
        self.send_control(TraceEvent::Resume {
            request_id: self.request_id.to_string(),
            activation: self.activation.clone(),
        });
    }

    pub fn request(&self, artifact_type: &str, data: Bytes, metadata: serde_json::Value) {
        if self.is_disabled() {
            return;
        }
        self.send_control(TraceEvent::Request {
            request_id: self.request_id.to_string(),
            artifact_type: artifact_type.to_owned(),
            data,
            metadata,
        });
    }

    pub fn artifact(
        &self,
        artifact_type: &str,
        source: &str,
        data: &[u8],
        metadata: serde_json::Value,
    ) {
        if self.is_disabled() {
            return;
        }
        self.send_control(TraceEvent::Artifact {
            request_id: self.request_id.to_string(),
            artifact_type: artifact_type.to_owned(),
            source: source.to_owned(),
            data: Bytes::copy_from_slice(data),
            metadata,
        });
    }

    pub fn linked_blob(
        &self,
        artifact_type: &str,
        source: &str,
        blob_id: &BlobId,
        metadata: serde_json::Value,
    ) {
        if self.is_disabled() {
            return;
        }
        self.send_control(TraceEvent::LinkedBlob {
            request_id: self.request_id.to_string(),
            artifact_type: artifact_type.to_owned(),
            source: source.to_owned(),
            blob_id: blob_id.clone(),
            metadata,
        });
    }

    pub fn response_started(&self, status: u16) {
        if self.is_disabled() {
            return;
        }
        self.send_control(TraceEvent::ResponseStarted {
            request_id: self.request_id.to_string(),
            status,
        });
    }

    pub fn response_chunk(&self, source: &str, data: Bytes) {
        if self.finished.load(Ordering::Acquire) || self.is_disabled() {
            return;
        }
        self.send_control(TraceEvent::ResponseChunk {
            request_id: self.request_id.to_string(),
            source: source.to_owned(),
            data,
        });
    }

    pub fn finish(&self, error: Option<&str>) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        if self.sender.is_none() {
            return;
        }
        // Finish is control traffic: it must reach the worker even after the
        // trace was marked disabled so the worker can drop its per-request state.
        self.send_control(TraceEvent::Finish {
            request_id: self.request_id.to_string(),
            error: error.map(str::to_owned),
        });
    }

    fn send_control(&self, event: TraceEvent) {
        let Some(sender) = &self.sender else {
            return;
        };
        if let Err(error) = sender.try_send(event) {
            tracing::warn!(
                request_id = %self.request_id,
                %error,
                "dropping Cursor trace event"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn lite_service_records_nothing_and_skips_the_worker() {
        let store = Store::connect_lite().await.unwrap();
        let service = CursorTraceService::new(store.clone());
        let recorder = service.recorder("request-1");
        assert!(recorder.is_disabled());
        recorder.begin(Some("conversation"), "local_byok", Some("model"));
        recorder.request(
            "bidi_request",
            Bytes::from_static(b"{}"),
            serde_json::json!({}),
        );
        recorder.artifact("bidi_request", "client", b"payload", serde_json::json!({}));
        recorder.response_chunk("byok_server", Bytes::from_static(b"data"));
        recorder.finish(None);
        let traces: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM cursor_run_traces")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(traces, 0);
    }
}
