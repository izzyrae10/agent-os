use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 1;

/// Commands go from UI -> Kernel
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum Command {
    Hello { ui_version: String },
    RunTask { prompt: String },
    Cancel { task_id: u64 },
}

/// Events go from Kernel -> UI
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum Event {
    HelloAck { protocol_version: u32 },

    TaskStarted { task_id: u64 },
    TokenDelta { task_id: u64, text: String },
    Log { level: u8, message: String },
    TaskFinished { task_id: u64 },

    Error { message: String },
}

#[derive(Debug)]
pub enum ProtocolError {
    LengthTooLarge(usize),
    DecodeFailed(String),
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtocolError::LengthTooLarge(n) => write!(f, "frame length too large: {}", n),
            ProtocolError::DecodeFailed(e) => write!(f, "decode failed: {}", e),
        }
    }
}

impl std::error::Error for ProtocolError {}

/// Serialize a Command payload (no length prefix).
pub fn encode_command(cmd: &Command) -> Result<Vec<u8>, ProtocolError> {
    postcard::to_stdvec(cmd).map_err(|e| ProtocolError::DecodeFailed(e.to_string()))
}

/// Deserialize a Command payload (no length prefix).
pub fn decode_command(payload: &[u8]) -> Result<Command, ProtocolError> {
    postcard::from_bytes(payload).map_err(|e| ProtocolError::DecodeFailed(e.to_string()))
}

/// Serialize an Event payload (no length prefix).
pub fn encode_event(evt: &Event) -> Result<Vec<u8>, ProtocolError> {
    postcard::to_stdvec(evt).map_err(|e| ProtocolError::DecodeFailed(e.to_string()))
}

/// Deserialize an Event payload (no length prefix).
pub fn decode_event(payload: &[u8]) -> Result<Event, ProtocolError> {
    postcard::from_bytes(payload).map_err(|e| ProtocolError::DecodeFailed(e.to_string()))
}

/// Length-prefix (u32 LE) a payload into a frame.
/// Frame format: [len: u32 little-endian][payload bytes...]
pub fn frame(payload: &[u8]) -> Result<Vec<u8>, ProtocolError> {
    if payload.len() > u32::MAX as usize {
        return Err(ProtocolError::LengthTooLarge(payload.len()));
    }
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Try to extract exactly one frame from the front of `buffer`.
/// Returns:
/// - Ok(Some((payload, consumed_bytes))) if a full frame is present
/// - Ok(None) if more data is needed
pub fn try_unframe(buffer: &[u8]) -> Result<Option<(Vec<u8>, usize)>, ProtocolError> {
    if buffer.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_le_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
    let total = 4 + len;
    if buffer.len() < total {
        return Ok(None);
    }
    let payload = buffer[4..total].to_vec();
    Ok(Some((payload, total)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_roundtrip() {
        let cmd = Command::RunTask {
            prompt: "hello".into(),
        };
        let bytes = encode_command(&cmd).unwrap();
        let decoded = decode_command(&bytes).unwrap();
        assert_eq!(cmd, decoded);
    }

    #[test]
    fn event_roundtrip() {
        let evt = Event::TokenDelta {
            task_id: 42,
            text: "world".into(),
        };
        let bytes = encode_event(&evt).unwrap();
        let decoded = decode_event(&bytes).unwrap();
        assert_eq!(evt, decoded);
    }

    #[test]
    fn framing_single() {
        let payload = b"abc123";
        let framed = frame(payload).unwrap();
        let got = try_unframe(&framed).unwrap().unwrap();
        assert_eq!(got.0, payload);
        assert_eq!(got.1, framed.len());
    }

    #[test]
    fn framing_two_frames_back_to_back() {
        let p1 = b"one";
        let p2 = b"two-two";

        let f1 = frame(p1).unwrap();
        let f2 = frame(p2).unwrap();

        let mut buf = Vec::new();
        buf.extend_from_slice(&f1);
        buf.extend_from_slice(&f2);

        // first
        let (a, consumed_a) = try_unframe(&buf).unwrap().unwrap();
        assert_eq!(a, p1);
        buf.drain(0..consumed_a);

        // second
        let (b, consumed_b) = try_unframe(&buf).unwrap().unwrap();
        assert_eq!(b, p2);
        assert_eq!(consumed_b, buf.len());
    }
}
