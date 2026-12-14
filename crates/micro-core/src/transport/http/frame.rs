//! Length-prefixed stream frames shared by HTTP/1.1 streams and `h2c-framed`.
//!
//! Wire layout: `u32` big-endian payload length, one kind byte, then payload.
//! Kinds: `0` DATA, `1` ERROR (UTF-8 `Micro-Error`), `2` EOS.

use std::collections::BTreeMap;

use bytes::Bytes;

use crate::{
    errors::{Error, Result},
    transport::Message,
};

use super::MAX_BODY;

pub(super) const FRAME_KIND_DATA: u8 = 0;
pub(super) const FRAME_KIND_ERROR: u8 = 1;
pub(super) const FRAME_KIND_EOS: u8 = 2;

/// Encodes one transport message as a length-prefixed frame.
pub(super) fn encode_frame(message: &Message) -> Result<Bytes> {
    let (kind, payload) = if let Some(raw) = message.header_get("Micro-Error") {
        if raw == crate::server::EOS {
            (FRAME_KIND_EOS, Bytes::new())
        } else {
            (FRAME_KIND_ERROR, Bytes::copy_from_slice(raw.as_bytes()))
        }
    } else {
        (FRAME_KIND_DATA, message.body.clone())
    };
    if payload.len() > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("frame exceeds {MAX_BODY} bytes"),
        ));
    }
    let length = u32::try_from(payload.len()).map_err(|_| {
        Error::bad_request(
            "go.micro.transport.http",
            format!("frame exceeds {} bytes", u32::MAX),
        )
    })?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.push(kind);
    frame.extend_from_slice(&payload);
    Ok(Bytes::from(frame))
}

/// Decodes one complete frame from `buffer`, leaving any remainder in place.
///
/// Returns `Ok(None)` when the buffer does not yet hold a full frame.
pub(super) fn try_decode_frame(
    buffer: &mut Vec<u8>,
    headers: BTreeMap<String, String>,
) -> Result<Option<Message>> {
    if buffer.len() < 5 {
        return Ok(None);
    }
    let length = u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
    if length > MAX_BODY {
        return Err(Error::bad_request(
            "go.micro.transport.http",
            format!("frame exceeds {MAX_BODY} bytes"),
        ));
    }
    let total = 5 + length;
    if buffer.len() < total {
        return Ok(None);
    }
    let kind = buffer[4];
    let payload = Bytes::copy_from_slice(&buffer[5..total]);
    buffer.drain(..total);
    Ok(Some(message_from_kind(kind, payload, headers)?))
}

/// Maps a decoded kind/payload pair onto a [`Message`].
pub(super) fn message_from_kind(
    kind: u8,
    payload: Bytes,
    headers: BTreeMap<String, String>,
) -> Result<Message> {
    let mut message = Message {
        header: headers,
        ..Message::default()
    };
    match kind {
        FRAME_KIND_DATA => message.body = payload,
        FRAME_KIND_ERROR => {
            let raw = String::from_utf8(payload.to_vec()).map_err(|err| {
                Error::bad_request(
                    "go.micro.transport.http",
                    format!("invalid error frame: {err}"),
                )
            })?;
            message.header_set("Micro-Error", &raw);
        }
        FRAME_KIND_EOS => {
            message.header_set("Micro-Error", crate::server::EOS);
        }
        _ => {
            return Err(Error::bad_request(
                "go.micro.transport.http",
                format!("unknown frame kind {kind}"),
            ));
        }
    }
    Ok(message)
}

/// Builds an EOS message carrying `headers`.
pub(super) fn eos_message(headers: BTreeMap<String, String>) -> Message {
    let mut message = Message {
        header: headers,
        ..Message::default()
    };
    message.header_set("Micro-Error", crate::server::EOS);
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_data_error_and_eos_frames() {
        let mut data = Message::default();
        data.header_set("Micro-Stream", "s1");
        data.body = Bytes::from_static(b"ping");
        let encoded = encode_frame(&data).expect("encode data");
        let mut buffer = encoded.to_vec();
        let decoded = try_decode_frame(
            &mut buffer,
            BTreeMap::from([("Micro-Stream".into(), "s1".into())]),
        )
        .expect("decode")
        .expect("complete");
        assert!(buffer.is_empty());
        assert_eq!(decoded.body, Bytes::from_static(b"ping"));
        assert_eq!(decoded.header_get("Micro-Stream"), Some("s1"));

        let mut error = Message::default();
        error.header_set(
            "Micro-Error",
            r#"{"id":"x","code":409,"detail":"c","status":"Conflict"}"#,
        );
        let encoded = encode_frame(&error).expect("encode error");
        let mut buffer = encoded.to_vec();
        let decoded = try_decode_frame(&mut buffer, BTreeMap::new())
            .expect("decode")
            .expect("complete");
        assert_eq!(
            decoded.header_get("Micro-Error"),
            Some(r#"{"id":"x","code":409,"detail":"c","status":"Conflict"}"#)
        );

        let mut eos = Message::default();
        eos.header_set("Micro-Error", crate::server::EOS);
        let encoded = encode_frame(&eos).expect("encode eos");
        let mut buffer = encoded.to_vec();
        let decoded = try_decode_frame(&mut buffer, BTreeMap::new())
            .expect("decode")
            .expect("complete");
        assert_eq!(decoded.header_get("Micro-Error"), Some(crate::server::EOS));
    }

    #[test]
    fn waits_for_a_complete_frame() {
        let mut data = Message::default();
        data.body = Bytes::from_static(b"abcdef");
        let encoded = encode_frame(&data).expect("encode");
        let mut buffer = encoded[..4].to_vec();
        assert!(
            try_decode_frame(&mut buffer, BTreeMap::new())
                .expect("incomplete")
                .is_none()
        );
        buffer.extend_from_slice(&encoded[4..]);
        let decoded = try_decode_frame(&mut buffer, BTreeMap::new())
            .expect("decode")
            .expect("complete");
        assert_eq!(decoded.body, Bytes::from_static(b"abcdef"));
    }
}
