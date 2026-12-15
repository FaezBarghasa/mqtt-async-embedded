//! # MQTT v5 Properties Codec and Strong Representations

use crate::error::PacketError;
use crate::varint::{read_utf8_string, read_variable_byte_integer, write_variable_byte_integer};
use heapless::Vec;

/// Low-level, zero-copy representation for fast wire parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct RawProperty<'a> {
    pub id: u8,
    pub data: &'a [u8],
}

/// Backwards-compatible type alias for low-level property parsing.
pub type Property<'a> = RawProperty<'a>;

/// High-level, strongly-typed representation of MQTT 5.0 properties for protocol engines.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum TypedProperty<'a> {
    PayloadFormatIndicator(bool),
    MessageExpiryInterval(u32),
    ContentType(&'a str),
    ResponseTopic(&'a str),
    CorrelationData(&'a [u8]),
    SubscriptionIdentifier(u32),
    SessionExpiryInterval(u32),
    AssignedClientIdentifier(&'a str),
    ServerKeepAlive(u16),
    AuthenticationMethod(&'a str),
    AuthenticationData(&'a [u8]),
    RequestProblemInformation(bool),
    WillDelayInterval(u32),
    RequestResponseInformation(bool),
    ResponseInformation(&'a str),
    ServerReference(&'a str),
    ReasonString(&'a str),
    ReceiveMaximum(u16),
    TopicAliasMaximum(u16),
    TopicAlias(u16),
    MaximumQoS(u8),
    RetainAvailable(bool),
    UserProperty(&'a str, &'a str),
    MaximumPacketSize(u32),
    WildcardSubscriptionAvailable(bool),
    SubscriptionIdentifierAvailable(bool),
    SharedSubscriptionAvailable(bool),
    Unknown(u8, &'a [u8]),
}

impl<'a> TypedProperty<'a> {
    /// Safely converts a raw wire property into a typed property.
    /// Returns None if the data is malformed (e.g. invalid UTF-8, wrong length).
    pub fn from_raw(raw: RawProperty<'a>) -> Option<Self> {
        match raw.id {
            0x01 => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::PayloadFormatIndicator(raw.data[0] == 1))
                } else {
                    None
                }
            }
            0x02 => {
                if raw.data.len() == 4 {
                    Some(TypedProperty::MessageExpiryInterval(u32::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x03 => {
                let mut cur = 0;
                let s = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::ContentType(s))
            }
            0x08 => {
                let mut cur = 0;
                let s = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::ResponseTopic(s))
            }
            0x09 => {
                if raw.data.len() >= 2 {
                    let len = u16::from_be_bytes([raw.data[0], raw.data[1]]) as usize;
                    if raw.data.len() >= 2 + len {
                        Some(TypedProperty::CorrelationData(&raw.data[2..2 + len]))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            0x0B => {
                let mut cur = 0;
                let val = read_variable_byte_integer(&mut cur, raw.data).ok()?;
                Some(TypedProperty::SubscriptionIdentifier(val as u32))
            }
            0x11 => {
                if raw.data.len() == 4 {
                    Some(TypedProperty::SessionExpiryInterval(u32::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x12 => {
                let mut cur = 0;
                let s = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::AssignedClientIdentifier(s))
            }
            0x13 => {
                if raw.data.len() == 2 {
                    Some(TypedProperty::ServerKeepAlive(u16::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x15 => {
                let mut cur = 0;
                let s = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::AuthenticationMethod(s))
            }
            0x16 => {
                if raw.data.len() >= 2 {
                    let len = u16::from_be_bytes([raw.data[0], raw.data[1]]) as usize;
                    if raw.data.len() >= 2 + len {
                        Some(TypedProperty::AuthenticationData(&raw.data[2..2 + len]))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            0x17 => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::RequestProblemInformation(raw.data[0] == 1))
                } else {
                    None
                }
            }
            0x18 => {
                if raw.data.len() == 4 {
                    Some(TypedProperty::WillDelayInterval(u32::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x19 => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::RequestResponseInformation(raw.data[0] == 1))
                } else {
                    None
                }
            }
            0x1A => {
                let mut cur = 0;
                let s = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::ResponseInformation(s))
            }
            0x1C => {
                let mut cur = 0;
                let s = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::ServerReference(s))
            }
            0x1F => {
                let mut cur = 0;
                let s = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::ReasonString(s))
            }
            0x21 => {
                if raw.data.len() == 2 {
                    Some(TypedProperty::ReceiveMaximum(u16::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x22 => {
                if raw.data.len() == 2 {
                    Some(TypedProperty::TopicAliasMaximum(u16::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x23 => {
                if raw.data.len() == 4 {
                    Some(TypedProperty::TopicAlias(u16::from_be_bytes([
                        raw.data[0],
                        raw.data[1],
                    ])))
                } else if raw.data.len() == 2 {
                    Some(TypedProperty::TopicAlias(u16::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x24 => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::MaximumQoS(raw.data[0]))
                } else {
                    None
                }
            }
            0x25 => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::RetainAvailable(raw.data[0] == 1))
                } else {
                    None
                }
            }
            0x26 => {
                let mut cur = 0;
                let key = read_utf8_string(&mut cur, raw.data).ok()?;
                let val = read_utf8_string(&mut cur, raw.data).ok()?;
                Some(TypedProperty::UserProperty(key, val))
            }
            0x27 => {
                if raw.data.len() == 4 {
                    Some(TypedProperty::MaximumPacketSize(u32::from_be_bytes(
                        raw.data.try_into().ok()?,
                    )))
                } else {
                    None
                }
            }
            0x28 => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::WildcardSubscriptionAvailable(
                        raw.data[0] == 1,
                    ))
                } else {
                    None
                }
            }
            0x29 => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::SubscriptionIdentifierAvailable(
                        raw.data[0] == 1,
                    ))
                } else {
                    None
                }
            }
            0x2A => {
                if raw.data.len() == 1 {
                    Some(TypedProperty::SharedSubscriptionAvailable(raw.data[0] == 1))
                } else {
                    None
                }
            }
            other => Some(TypedProperty::Unknown(other, raw.data)),
        }
    }
}

/// Reads MQTT v5 properties from the buffer into low-level raw representations.
pub fn read_properties<'a>(
    cursor: &mut usize,
    buf: &'a [u8],
) -> Result<Vec<RawProperty<'a>, 8>, PacketError> {
    let mut properties = Vec::new();
    let prop_len = read_variable_byte_integer(cursor, buf)?;
    let prop_end = *cursor + prop_len;

    if prop_end > buf.len() {
        return Err(PacketError::IncompletePacket);
    }

    while *cursor < prop_end {
        let id = buf[*cursor];
        *cursor += 1;
        let data_start = *cursor;
        let data_len = match id {
            // Byte properties
            0x01 | 0x17 | 0x19 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2A => 1,
            // 2-byte integer properties
            0x13 | 0x21 | 0x22 | 0x23 => 2,
            // 4-byte integer properties
            0x02 | 0x11 | 0x18 | 0x27 => 4,
            // UTF-8 string or binary data
            0x03 | 0x08 | 0x12 | 0x15 | 0x1A | 0x1C | 0x1F | 0x09 | 0x16 => {
                let len = u16::from_be_bytes([
                    *buf.get(data_start).ok_or(PacketError::MalformedPacket)?,
                    *buf.get(data_start + 1)
                        .ok_or(PacketError::MalformedPacket)?,
                ]) as usize;
                2 + len
            }
            // User Property (pair of UTF-8 strings)
            0x26 => {
                let key_len = u16::from_be_bytes([
                    *buf.get(data_start).ok_or(PacketError::MalformedPacket)?,
                    *buf.get(data_start + 1)
                        .ok_or(PacketError::MalformedPacket)?,
                ]) as usize;
                let val_start = data_start + 2 + key_len;
                let val_len = u16::from_be_bytes([
                    *buf.get(val_start).ok_or(PacketError::MalformedPacket)?,
                    *buf.get(val_start + 1).ok_or(PacketError::MalformedPacket)?,
                ]) as usize;
                2 + key_len + 2 + val_len
            }
            // Variable Byte Integer properties
            0x0B => {
                let mut temp_cursor = data_start;
                let _ = read_variable_byte_integer(&mut temp_cursor, buf)?;
                temp_cursor - data_start
            }
            _ => 1,
        };

        if data_start + data_len > prop_end {
            return Err(PacketError::MalformedPacket);
        }
        *cursor += data_len;
        properties
            .push(RawProperty {
                id,
                data: &buf[data_start..data_start + data_len],
            })
            .map_err(|_| PacketError::TooManyProperties)?;
    }
    Ok(properties)
}

/// Returns the total encoded byte length of `properties` including the leading varint length.
pub fn properties_encoded_len(properties: &[RawProperty]) -> Result<usize, PacketError> {
    let mut total_prop_len = 0usize;
    for prop in properties {
        total_prop_len = total_prop_len
            .checked_add(1 + prop.data.len())
            .ok_or(PacketError::PayloadTooLarge)?;
    }
    let vbi_len = crate::varint::varint_len(total_prop_len)?;
    vbi_len
        .checked_add(total_prop_len)
        .ok_or(PacketError::PayloadTooLarge)
}

/// Writes MQTT v5 properties to the buffer.
pub fn write_properties(
    cursor: &mut usize,
    buf: &mut [u8],
    properties: &[RawProperty],
) -> Result<(), PacketError> {
    let mut total_prop_len = 0;
    for prop in properties {
        total_prop_len += 1 + prop.data.len();
    }

    write_variable_byte_integer(cursor, buf, total_prop_len)?;
    for prop in properties {
        *buf.get_mut(*cursor).ok_or(PacketError::BufferTooSmall)? = prop.id;
        *cursor += 1;
        let end = *cursor + prop.data.len();
        buf.get_mut(*cursor..end)
            .ok_or(PacketError::BufferTooSmall)?
            .copy_from_slice(prop.data);
        *cursor += prop.data.len();
    }
    Ok(())
}
