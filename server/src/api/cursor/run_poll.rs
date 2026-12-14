//! Serves HTTP/1.0 compatibility-mode clients through `AgentService/RunPoll`.
//!
//! Grok Build polls one server message per `BidiPollResponse`: `data` is the
//! hex-encoded serialized AgentServerMessage and `seqno` must increase from
//! zero across every poll request of the same run. The transport output hub
//! replays its history to each new subscriber, so a durable per-run cursor is
//! enough to resume after a reconnect without rewinding or duplicating a
//! sequence number.
use std::{convert::Infallible, sync::Arc};

use axum::{
    body::Body,
    http::{header, HeaderValue, Response, StatusCode},
};
use bytes::Bytes;
use tokio::sync::mpsc;

use crate::{
    cursor::{
        protocol::{
            connect::{self, END_STREAM_FLAG},
            proto::aiserver::v1 as ai,
        },
        services::observability::CursorTraceRecorder,
        transport::TransportRegistry,
    },
    Result,
};

pub async fn stream(registry: &TransportRegistry, request_id: &str) -> Result<Response<Body>> {
    let handle = registry.get_or_create(request_id).await?;
    let receiver = handle.subscribe();
    let sequence = registry.poll_sequence(request_id).await;
    let request_id = request_id.to_string();
    let body_stream = local_body_stream(receiver, sequence, request_id);
    let mut response = Response::new(Body::from_stream(body_stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/connect+proto"),
    );
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    Ok(response)
}

/// Upstream polls are ordinary server-streaming responses; reuse the RunSSE
/// forwarding lifecycle so the upstream generation is released when the
/// stream closes.
pub async fn upstream(
    registry: TransportRegistry,
    request_id: String,
    generation: u64,
    response: Response<Body>,
    trace: Option<CursorTraceRecorder>,
) -> Response<Body> {
    super::run_sse::upstream(registry, request_id, generation, response, trace).await
}

fn local_body_stream(
    mut receiver: mpsc::UnboundedReceiver<Bytes>,
    sequence: Arc<tokio::sync::Mutex<i64>>,
    request_id: String,
) -> impl tokio_stream::Stream<Item = std::result::Result<Bytes, Infallible>> {
    async_stream::stream! {
        // Serialises overlapping poll requests for the same run and keeps the
        // cursor alive while the client is disconnected.
        let mut sequence = sequence.lock().await;
        let mut sent = *sequence;
        let mut delivered = 0i64;
        let mut ended = false;
        while !ended {
            let Some(chunk) = receiver.recv().await else { break; };
            let frames = match connect::decode_frames(&chunk) {
                Ok(frames) => frames,
                Err(error) => {
                    tracing::warn!(request_id = %request_id, %error, "run poll ignored a malformed Connect frame");
                    continue;
                }
            };
            for (flags, payload) in frames {
                if flags & END_STREAM_FLAG != 0 {
                    if payload.as_ref() != b"{}" {
                        tracing::warn!(
                            request_id = %request_id,
                            frame = %String::from_utf8_lossy(&payload),
                            "run poll stream ended with a Connect error frame"
                        );
                    }
                    ended = true;
                    continue;
                }
                if delivered < sent {
                    // Already delivered by an earlier poll request; the output
                    // hub replays its full history on every subscription.
                    delivered += 1;
                    continue;
                }
                let poll = ai::BidiPollResponse {
                    seqno: sent,
                    data: hex::encode(&payload),
                    eof: None,
                };
                match connect::encode_message(&poll) {
                    Ok(frame) => {
                        sent += 1;
                        delivered += 1;
                        *sequence = sent;
                        yield Ok::<Bytes, Infallible>(frame);
                    }
                    Err(error) => {
                        tracing::error!(request_id = %request_id, %error, "run poll failed to encode a response");
                        ended = true;
                        break;
                    }
                }
            }
        }
        let eof = ai::BidiPollResponse {
            seqno: sent,
            data: String::new(),
            eof: Some(true),
        };
        if let Ok(frame) = connect::encode_message(&eof) {
            yield Ok::<Bytes, Infallible>(frame);
        }
        yield Ok::<Bytes, Infallible>(connect::encode_end_stream());
    }
}
