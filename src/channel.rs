use std::collections::HashMap;
use std::time::{Duration, Instant};
use crate::packet;
use crate::packet::{PacketType, ReliablePacket};

pub enum DecodeResult {
    Reliable {
        ordered: bool,
        payload: Vec<Vec<u8>>,
        ack_packet: Option<Vec<u8>>,
    },
    Unreliable {
        payload: Vec<Vec<u8>>,
    },
    Ack {
        acked_seq: u32
    },
    None,
}

/// A wrapper for sending reliable packets over UDP.
/// Handles acknowledgement and ordering.
pub struct Channel {
    next_seq_num: u32,
    sent_packets: HashMap<u32, ReliablePacket>,

    expected_seq: u32,
    packet_buff: HashMap<u32, Vec<u8>>,
}

impl Channel {
    pub fn new() -> Self {
        Self {
            next_seq_num: 0,
            sent_packets: HashMap::new(),
            expected_seq: 0,
            packet_buff: HashMap::new(),
        }
    }

    /// Wraps reliability around the given `data`.
    /// Returns the packet to send.
    pub fn encode(&mut self, data: &[u8], packet_type: PacketType) -> Vec<u8> {
        let pkt = match packet_type {
            PacketType::Unreliable => {
                let mut pkt = packet::make_header(&packet_type, None);
                pkt.extend(data);
                pkt
            }
            PacketType::ReliableUnordered | PacketType::ReliableOrdered => {
                let mut pkt = packet::make_header(&packet_type, Some(self.next_seq_num));
                pkt.extend(data);

                let rp = ReliablePacket {
                    pkt_type: packet_type,
                    data: data.into(),
                    sent_at: Instant::now(),
                    resend_count: 0,
                };

                self.insert_pack(rp);
                self.advance_seq();

                pkt
            }
            PacketType::Ack => data.to_vec()
        };

        pkt
    }

    pub fn decode(&mut self, data: &[u8]) -> DecodeResult {
        let Some(header) = packet::split_header(data) else {
            return DecodeResult::None;
        };

        match header.pkt_type {
            PacketType::Unreliable => {
                DecodeResult::Unreliable {
                    payload: vec![header.payload],
                }
            }
            PacketType::ReliableUnordered => {
                self.decode_reliable_unordered(header.seq.unwrap(), header.payload)
            }
            PacketType::ReliableOrdered => {
                self.decode_reliable_ordered(header.seq.unwrap(), header.payload)
            }
            PacketType::Ack => {
                self.decode_ack(header.seq.unwrap())
            }
        }
    }

    /// Returns which packets have not been acknowledged since `resend_interval`.
    pub fn collect_resends(&mut self, resend_interval: Duration) -> Vec<Vec<u8>> {
        let mut resends = Vec::new();

        for (&seq, rp) in self.sent_packets.iter_mut() {
            if rp.sent_at.elapsed() > resend_interval {
                let mut pkt = packet::make_header(&rp.pkt_type, Some(seq));
                pkt.extend(&rp.data);
                resends.push(pkt);

                rp.resend_count += 1;
                rp.sent_at = Instant::now();
            }
        }

        resends
    }

    /// Handles the receival of reliable, unordered packets.
    fn decode_reliable_unordered(&self, seq: u32, payload: Vec<u8>) -> DecodeResult {
        let ack_packet = packet::make_header(&PacketType::Ack, Some(seq));
        DecodeResult::Reliable {
            ordered: false,
            payload: vec![payload],
            ack_packet: Some(ack_packet)
        }
    }

    /// Handles the receival of reliable, ordered packets.
    fn decode_reliable_ordered(&mut self, seq: u32, payload: Vec<u8>) -> DecodeResult {
        let ack_packet = packet::make_header(&PacketType::Ack, Some(seq));

        if seq == self.expected_seq {
            let mut pkts = vec![payload];
            self.expected_seq += 1;

            while let Some(buffered_pkt) = self.packet_buff.remove(&self.expected_seq) {
                pkts.push(buffered_pkt);
                self.expected_seq += 1;
            }

            return DecodeResult::Reliable {
                ordered: true,
                payload: pkts,
                ack_packet: Some(ack_packet)
            };
        } else if seq > self.expected_seq {
            self.packet_buff.insert(
                seq,
                payload
            );

            return DecodeResult::Reliable {
                ordered: true,
                payload: vec![],
                ack_packet: Some(ack_packet)
            };
        } else if seq < self.expected_seq {
            return DecodeResult::Reliable {
                ordered: true,
                payload: vec![],
                ack_packet: Some(ack_packet)
            };
        }

        DecodeResult::None
    }

    /// Handles the receival of acknowledgement packets.
    fn decode_ack(&mut self, seq: u32) -> DecodeResult {
        self.sent_packets.remove(&seq);

        DecodeResult::Ack {
            acked_seq: seq
        }
    }

    /// Advances the sequence number.
    fn advance_seq(&mut self) {
        self.next_seq_num = self.next_seq_num.wrapping_add(1);
    }

    /// Inserts a reliable packet into the `sent_packets` HashMap.
    fn insert_pack(&mut self, pack: ReliablePacket) {
        self.sent_packets.insert(
            self.next_seq_num,
            pack
        );
    }
}
