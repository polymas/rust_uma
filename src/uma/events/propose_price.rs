use super::{
    DecodeError, RpcLog, build_chain,
    common::{ProposePrice, UmaEvent},
    parse_data, parse_request, word_u64,
};

/// Data words: identifier, timestamp, ancillary offset, proposedPrice,
/// expirationTimestamp, currency.
pub fn parse(
    raw: &RpcLog,
    received_at_us: u64,
    v3_requesters: &[[u8; 20]],
) -> Result<UmaEvent, DecodeError> {
    if raw.topics.len() < 3 {
        return Err(DecodeError::Topic);
    }
    let data = parse_data(raw, 4)?;
    // A value that does not fit u64 is not a timestamp; leave it unknown
    // rather than fail a signal over a field nothing here depends on.
    let expires_at_unix = if data.len() >= 5 * 32 {
        word_u64(&data, 4, "expirationTimestamp").unwrap_or(0)
    } else {
        0
    };
    Ok(UmaEvent::ProposePrice(ProposePrice {
        chain: build_chain(raw, received_at_us)?,
        request: parse_request(raw, &data, v3_requesters, expires_at_unix)?,
    }))
}
