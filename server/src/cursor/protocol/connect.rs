//! Encodes and decodes Connect protocol frames.
use std::io::Read as _;

use bytes::{BufMut, Bytes, BytesMut};
use prost::Message;
use serde::Serialize;

use crate::{Error, Result};

/// Per-envelope flag: the payload is compressed with the encoding named by
/// `Connect-Content-Encoding` (gzip for Grok Build's Connect transport).
pub const COMPRESSED_FLAG: u8 = 0x01;
pub const END_STREAM_FLAG: u8 = 0x02;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectCode {
    Canceled,
    InvalidArgument,
    NotFound,
    FailedPrecondition,
    Unavailable,
    Internal,
}

impl ConnectCode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Canceled => "canceled",
            Self::InvalidArgument => "invalid_argument",
            Self::NotFound => "not_found",
            Self::FailedPrecondition => "failed_precondition",
            Self::Unavailable => "unavailable",
            Self::Internal => "internal",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ConnectErrorDetail {
    #[serde(rename = "type")]
    pub type_name: String,
    pub value: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectStreamError {
    pub code: ConnectCode,
    pub message: String,
    pub details: Vec<ConnectErrorDetail>,
}

#[derive(Serialize)]
struct EndStreamResponse<'a> {
    error: WireError<'a>,
}

#[derive(Serialize)]
struct WireError<'a> {
    code: &'static str,
    #[serde(skip_serializing_if = "str::is_empty")]
    message: &'a str,
    #[serde(skip_serializing_if = "details_are_empty")]
    details: &'a [ConnectErrorDetail],
}

fn details_are_empty(details: &&[ConnectErrorDetail]) -> bool {
    details.is_empty()
}

pub fn encode_message<M: Message>(message: &M) -> Result<Bytes> {
    let len = message.encoded_len();
    let mut output = BytesMut::with_capacity(5 + len);
    output.put_u8(0);
    output.put_u32(len as u32);
    message.encode(&mut output)?;
    Ok(output.freeze())
}

pub fn encode_end_stream() -> Bytes {
    encode_end_stream_payload(b"{}")
}

pub fn encode_error_end_stream(error: &ConnectStreamError) -> Result<Bytes> {
    let payload = serde_json::to_vec(&EndStreamResponse {
        error: WireError {
            code: error.code.as_str(),
            message: &error.message,
            details: &error.details,
        },
    })?;
    Ok(encode_end_stream_payload(&payload))
}

fn encode_end_stream_payload(payload: &[u8]) -> Bytes {
    let mut output = BytesMut::with_capacity(5 + payload.len());
    output.put_u8(END_STREAM_FLAG);
    output.put_u32(payload.len() as u32);
    output.extend_from_slice(payload);
    output.freeze()
}

pub fn decode_unary<M: Message + Default>(body: &[u8]) -> Result<M> {
    if body.len() >= 5 {
        let flags = body[0];
        let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
        if flags & END_STREAM_FLAG == 0 && length == body.len() - 5 {
            return Ok(M::decode(&body[5..])?);
        }
    }
    Ok(M::decode(body)?)
}

/// Takes one complete envelope off the front of `buffer`.
///
/// Returns `None` when the buffer does not yet hold a complete frame; the
/// caller keeps the bytes and appends the next network chunk.
pub fn take_frame(buffer: &mut BytesMut) -> Option<(u8, Bytes)> {
    if buffer.len() < 5 {
        return None;
    }
    let length = u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]) as usize;
    let total = 5usize.checked_add(length)?;
    if buffer.len() < total {
        return None;
    }
    let frame = buffer.split_to(total).freeze();
    let flags = frame[0];
    Some((flags, frame.slice(5..)))
}

/// Decompresses one Connect envelope payload when its compressed flag is set.
///
/// The streaming transport compresses individual messages above its threshold
/// (1024 bytes by default) and announces the codec in
/// `Connect-Content-Encoding`. Unary methods use HTTP `Content-Encoding`
/// instead, which the axum decompression layer already removes.
pub fn unpack_payload(flags: u8, payload: Bytes, encoding: Option<&str>) -> Result<Bytes> {
    if flags & COMPRESSED_FLAG == 0 {
        return Ok(payload);
    }
    let encoding = encoding.unwrap_or("gzip").trim().to_ascii_lowercase();
    match encoding.as_str() {
        "identity" | "" => Ok(payload),
        "gzip" | "x-gzip" => {
            let mut decoder = flate2::read::GzDecoder::new(payload.as_ref());
            let mut output = Vec::new();
            decoder.read_to_end(&mut output).map_err(|error| {
                Error::Protocol(format!("invalid gzip Connect payload: {error}"))
            })?;
            Ok(Bytes::from(output))
        }
        other => Err(Error::Protocol(format!(
            "unsupported Connect compression: {other}"
        ))),
    }
}

pub fn decode_frames(mut body: &[u8]) -> Result<Vec<(u8, Bytes)>> {
    let mut frames = Vec::new();
    while !body.is_empty() {
        if body.len() < 5 {
            return Err(Error::Protocol("truncated Connect envelope".into()));
        }
        let flags = body[0];
        let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
        body = &body[5..];
        if body.len() < length {
            return Err(Error::Protocol("truncated Connect payload".into()));
        }
        frames.push((flags, Bytes::copy_from_slice(&body[..length])));
        body = &body[length..];
    }
    Ok(frames)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use flate2::{write::GzEncoder, Compression};

    use super::*;

    #[test]
    fn take_frame_waits_for_complete_envelopes() {
        let mut buffer = BytesMut::from(&[0u8, 0, 0, 0, 3, 1, 2, 3, 0, 0, 0, 0, 1, 9][..]);
        let (flags, payload) = take_frame(&mut buffer).expect("complete frame");
        assert_eq!((flags, payload.as_ref()), (0, &[1u8, 2, 3][..]));
        assert_eq!(buffer.as_ref(), &[0, 0, 0, 0, 1, 9]);
        let (flags, payload) = take_frame(&mut buffer).expect("second frame");
        assert_eq!((flags, payload.as_ref()), (0, &[9u8][..]));
        assert!(buffer.is_empty());

        let mut partial = BytesMut::from(&[0u8, 0, 0, 0, 3, 1][..]);
        assert!(take_frame(&mut partial).is_none());
        assert_eq!(partial.len(), 6, "incomplete envelopes stay buffered");
    }

    #[test]
    fn unpack_payload_gunzips_only_flagged_frames() {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(b"hello").unwrap();
        let gz = encoder.finish().unwrap();

        let unpacked = unpack_payload(COMPRESSED_FLAG, Bytes::from(gz.clone()), Some("gzip"))
            .expect("gzip payload");
        assert_eq!(unpacked.as_ref(), b"hello");
        assert_eq!(
            unpack_payload(0, Bytes::from_static(b"plain"), None)
                .unwrap()
                .as_ref(),
            b"plain"
        );
        assert_eq!(
            unpack_payload(COMPRESSED_FLAG, Bytes::from(gz.clone()), Some("identity"))
                .unwrap()
                .len(),
            gz.len()
        );
        assert!(unpack_payload(COMPRESSED_FLAG, Bytes::from_static(b"x"), Some("br")).is_err());
        assert!(unpack_payload(COMPRESSED_FLAG, Bytes::from_static(b"x"), Some("gzip")).is_err());
    }
}
