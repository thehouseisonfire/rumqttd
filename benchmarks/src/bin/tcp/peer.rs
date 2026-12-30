use bytes::{Buf, BufMut, Bytes, BytesMut};
use rumqttd::protocol::{
    Connect, ConnectReturnCode, Error, Filter, Packet, Protocol, Publish, QoS, RetainForwardRule,
    Subscribe, SubscribeReasonCode,
};
use std::{net::SocketAddr, time::Instant};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpSocket, TcpStream},
};

use super::Result;

const TOPIC: &str = "bench/tcp";
pub const PAYLOAD: usize = 256;

pub struct Peer<P> {
    codec: P,
    socket: TcpStream,
    input: BytesMut,
    output: BytesMut,
}

impl<P: Protocol> Peer<P> {
    pub async fn connect(addr: SocketAddr, codec: P, id: String, slow: bool) -> Result<Self> {
        let socket = TcpSocket::new_v4()?;
        if slow {
            socket.set_recv_buffer_size(8192)?;
        }
        let socket = socket.connect(addr).await?;
        socket.set_nodelay(true)?;
        let mut peer = Self {
            codec,
            socket,
            input: BytesMut::new(),
            output: BytesMut::new(),
        };
        let connect = Connect {
            keep_alive: 60,
            client_id: id,
            clean_session: true,
        };
        peer.write(Packet::Connect(connect, None, None, None, None))?;
        peer.flush().await?;
        match peer.read().await? {
            Packet::ConnAck(ack, _)
                if ack.code == ConnectReturnCode::Success && !ack.session_present =>
            {
                Ok(peer)
            }
            packet => Err(format!("unexpected CONNACK: {packet:?}").into()),
        }
    }

    fn write(&mut self, packet: Packet) -> Result<()> {
        self.codec.write(packet, &mut self.output)?;
        Ok(())
    }

    pub async fn flush(&mut self) -> Result<()> {
        self.socket.write_all(&self.output).await?;
        self.output.clear();
        Ok(())
    }

    async fn read(&mut self) -> Result<Packet> {
        loop {
            match self.codec.read_mut(&mut self.input, 65536) {
                Ok(packet) => return Ok(packet),
                Err(Error::InsufficientBytes(_)) => {
                    self.input.reserve(8192);
                    if self.socket.read_buf(&mut self.input).await? == 0 {
                        return Err("unexpected broker EOF".into());
                    }
                    // Keep delayed ACKs at the receiver out of closed-loop batch timings.
                    #[cfg(target_os = "linux")]
                    self.socket.set_quickack(true)?;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    pub async fn subscribe(&mut self) -> Result<()> {
        let filter = Filter {
            path: TOPIC.into(),
            qos: QoS::AtMostOnce,
            nolocal: false,
            preserve_retain: false,
            retain_forward_rule: RetainForwardRule::OnEverySubscribe,
        };
        self.write(Packet::Subscribe(
            Subscribe {
                pkid: 1,
                filters: vec![filter],
            },
            None,
        ))?;
        self.flush().await?;
        match self.read().await? {
            Packet::SubAck(ack, _)
                if ack.pkid == 1
                    && matches!(
                        ack.return_codes.as_slice(),
                        [
                            SubscribeReasonCode::QoS0
                                | SubscribeReasonCode::Success(QoS::AtMostOnce)
                        ]
                    ) =>
            {
                Ok(())
            }
            packet => Err(format!("unexpected SUBACK: {packet:?}").into()),
        }
    }

    pub fn publish(&mut self, source: usize, sequence: usize, start: Instant) -> Result<()> {
        let mut payload = BytesMut::with_capacity(PAYLOAD);
        payload.put_u32(source as u32);
        payload.put_u32(sequence as u32);
        payload.put_u64(start.elapsed().as_nanos() as u64);
        payload.resize(PAYLOAD, 0xa5);
        let message = Publish::new(
            Bytes::from_static(TOPIC.as_bytes()),
            payload.freeze(),
            false,
        );
        self.write(Packet::Publish(message, None))
    }

    pub async fn receive(&mut self, start: Instant) -> Result<(usize, usize, u64)> {
        let Packet::Publish(message, _) = self.read().await? else {
            return Err("expected PUBLISH".into());
        };
        let elapsed = start.elapsed().as_nanos() as u64;
        let mut payload = message.payload;
        if message.topic != TOPIC.as_bytes() || message.retain || payload.len() != PAYLOAD {
            return Err("wrong topic, retain flag or payload length".into());
        }
        let source = payload.get_u32() as usize;
        let sequence = payload.get_u32() as usize;
        let latency = elapsed
            .checked_sub(payload.get_u64())
            .ok_or("invalid timestamp")?;
        if payload[..] != [0xa5; PAYLOAD - 16] {
            return Err("corrupt payload".into());
        }
        Ok((source, sequence, latency))
    }

    pub async fn disconnect(mut self) -> Result<()> {
        // Normal DISCONNECT without properties is identical in both versions.
        self.socket.write_all(&[0xe0, 0]).await?;
        if !self.input.is_empty() || self.socket.read(&mut [0]).await? != 0 {
            return Err("unexpected trailing delivery".into());
        }
        Ok(())
    }
}
