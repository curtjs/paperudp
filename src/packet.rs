use std::time::Instant;

#[derive(Debug)]
pub enum PacketType {
    Unreliable,
    ReliableUnordered,
    ReliableOrdered,
    Ack,
}

impl PacketType {
    pub fn to_byte(&self) -> u8 {
        match self {
            PacketType::Unreliable => 0,
            PacketType::ReliableUnordered => 1,
            PacketType::ReliableOrdered => 2,
            PacketType::Ack => 3,
        }
    }

    // TODO: return a Result if it fails rather than silent failure
    pub fn from_byte(b: u8) -> Self {
        match b {
            0 => PacketType::Unreliable,
            1 => PacketType::ReliableUnordered,
            2 => PacketType::ReliableOrdered,
            3 => PacketType::Ack,
            _ => PacketType::Unreliable
        }
    }
}

/// Data structure to describe a packet sent reliably.
#[derive(Debug)]
pub struct ReliablePacket {
    pub pkt_type: PacketType,
    pub data: Vec<u8>,
    pub sent_at: Instant,
    pub resend_count: u32,
}

pub struct PacketHeader {
    pub pkt_type: PacketType,
    pub seq: Option<u32>,
    pub payload: Vec<u8>,
}

const HEADER_LEN: usize = 5;

/// Generates a header from the given parameters.
pub fn make_header(packet_type: &PacketType, seq: Option<u32>) -> Vec<u8> {
    let mut h: Vec<u8> = Vec::new();
    h.push(packet_type.to_byte());
    if let Some(seq) = seq {
        h.extend(seq.to_be_bytes());
    }
    h
}

pub fn split_header(pkt: &[u8]) -> Option<PacketHeader> {
    if pkt.is_empty() {
        return None;
    }

    let pkt_type = PacketType::from_byte(pkt[0]);

    match pkt_type {
        PacketType::Unreliable => {
            Some(PacketHeader {
                pkt_type,
                seq: None,
                payload: pkt[1..].to_vec(),
            })
        }
        _ => {
            if pkt.len() < HEADER_LEN {
                return None;
            }

            let seq = u32::from_be_bytes(pkt[1..HEADER_LEN].try_into().expect("Bytes exist"));
            let payload = pkt[HEADER_LEN..].to_vec();
            Some(PacketHeader {
                pkt_type,
                seq: Some(seq),
                payload,
            })
        }
    }
}
