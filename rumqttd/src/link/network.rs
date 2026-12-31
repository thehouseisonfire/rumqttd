use bytes::BytesMut;
use std::{
    collections::VecDeque,
    io::{self, ErrorKind},
    pin::Pin,
    task::{Poll, ready},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::{Duration, Instant, timeout_at},
};

use crate::protocol::{self, Packet, Protocol};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O = {0}")]
    Io(#[from] io::Error),
    #[error("Invalid data = {0}")]
    Protocol(#[from] protocol::Error),
    #[error("Keep alive timeout")]
    KeepAlive,
    #[error("Connection setup timed out")]
    SetupTimeout,
}

pub(crate) fn check_setup_deadline(deadline: Instant) -> Result<(), Error> {
    if Instant::now() >= deadline {
        return Err(Error::SetupTimeout);
    }
    Ok(())
}

/// Network transforms packets <-> frames efficiently. It takes
/// advantage of pre-allocation, buffering and vectorization when
/// appropriate to achieve performance
pub struct Network<P> {
    /// Socket for IO
    socket: Box<dyn N>,
    /// Buffered reads
    read: BytesMut,
    /// Buffered writes
    write: BytesMut,
    /// Maximum packet size
    max_incoming_size: usize,
    /// Maximum connection buffer count. TODO: Change this to use bytes for deterministicness
    max_connection_buffer_len: usize,
    /// Keep alive timeout
    keepalive: Option<Duration>,
    deadline: Option<Instant>,
    /// Protocol
    pub(super) protocol: P,
}

impl<P: Protocol> Network<P> {
    pub fn new(
        socket: Box<dyn N>,
        max_incoming_size: usize,
        max_connection_buffer_len: usize,
        protocol: P,
    ) -> Network<P> {
        Network {
            socket,
            read: BytesMut::with_capacity(10 * 1024),
            write: BytesMut::with_capacity(10 * 1024),
            max_incoming_size,
            max_connection_buffer_len,
            keepalive: None,
            deadline: None,
            protocol,
        }
    }

    pub fn set_keepalive(&mut self, keepalive: u16) {
        self.keepalive =
            (keepalive != 0).then(|| Duration::from_millis(u64::from(keepalive) * 1500));
        self.packet_received();
    }

    fn packet_received(&mut self) {
        self.deadline = self.keepalive.map(|interval| Instant::now() + interval);
    }

    /// The buffer and deadline outlive a cancelled read in the remote link's select loop.
    async fn read_bytes(&mut self, required: usize) -> io::Result<()> {
        let start = self.read.len();
        while self.read.len() - start < required {
            if self.socket.read_buf(&mut self.read).await? == 0 {
                return Err(if self.read.is_empty() {
                    io::Error::new(ErrorKind::ConnectionAborted, "connection closed by peer")
                } else {
                    io::Error::new(ErrorKind::ConnectionReset, "connection reset by peer")
                });
            }
        }
        Ok(())
    }

    /// Waits on network for 1 packet
    pub async fn read(&mut self) -> Result<Packet, Error> {
        loop {
            let required = match Protocol::read_mut(
                &mut self.protocol,
                &mut self.read,
                self.max_incoming_size,
            ) {
                Ok(packet) => {
                    self.packet_received();
                    return Ok(packet);
                }
                Err(protocol::Error::InsufficientBytes(required)) => required,
                Err(e) => return Err(e.into()),
            };

            match self.deadline {
                Some(deadline) => {
                    // timeout_at polls the socket first. Check both a resumed
                    // frame and a pending read woken after its deadline.
                    if Instant::now() >= deadline {
                        return Err(Error::KeepAlive);
                    }
                    timeout_at(deadline, self.read_bytes(required))
                        .await
                        .map_err(|_| Error::KeepAlive)??;
                    if Instant::now() >= deadline {
                        return Err(Error::KeepAlive);
                    }
                }
                None => self.read_bytes(required).await?,
            }
        }
    }

    /// Decode buffered packets up to and including the first DISCONNECT.
    pub fn readv(&mut self, packets: &mut VecDeque<Packet>) -> Result<usize, Error> {
        let initial_len = packets.len();
        while !matches!(packets.back(), Some(Packet::Disconnect(..))) {
            match self
                .protocol
                .read_mut(&mut self.read, self.max_incoming_size)
            {
                Ok(packet) => {
                    packets.push_back(packet);
                    if packets.len() >= self.max_connection_buffer_len {
                        break;
                    }
                }
                Err(protocol::Error::InsufficientBytes(_)) => break,
                Err(e) => return Err(io::Error::new(ErrorKind::InvalidData, e.to_string()).into()),
            }
        }
        if packets.len() != initial_len {
            self.packet_received();
        }
        Ok(packets.len())
    }

    pub async fn write(&mut self, packet: Packet) -> Result<(), Error> {
        Protocol::write(&self.protocol, packet, &mut self.write)?;
        self.socket.write_all(&self.write).await?;
        self.write.clear();
        Ok(())
    }

    /// The listener's timeout wakes stalled tasks, but cannot interrupt a
    /// synchronous encoder or multiple successful writes in the same poll.
    pub async fn write_connack(
        &mut self,
        ack: protocol::ConnAck,
        properties: Option<protocol::ConnAckProperties>,
        deadline: Instant,
    ) -> Result<(), Error> {
        check_setup_deadline(deadline)?;
        self.protocol
            .write(Packet::ConnAck(ack, properties), &mut self.write)?;

        let mut socket = Pin::new(&mut self.socket);
        let mut remaining = &self.write[..];
        std::future::poll_fn(|cx| {
            while !remaining.is_empty() {
                check_setup_deadline(deadline)?;
                match ready!(socket.as_mut().poll_write(cx, remaining)) {
                    Ok(0) => return Poll::Ready(Err(io::Error::from(ErrorKind::WriteZero).into())),
                    Ok(n) => remaining = &remaining[n..],
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Poll::Ready(Err(e.into())),
                }
            }

            check_setup_deadline(deadline)?;
            ready!(socket.as_mut().poll_flush(cx))?;
            Poll::Ready(check_setup_deadline(deadline))
        })
        .await?;
        self.write.clear();
        Ok(())
    }

    pub async fn writev(&mut self, packets: VecDeque<Packet>) -> Result<(), Error> {
        let disconnect = matches!(packets.back(), Some(Packet::Disconnect(..)));
        for packet in packets {
            Protocol::write(&self.protocol, packet, &mut self.write)?;
        }
        self.socket.write_all(&self.write).await?;
        self.write.clear();
        if disconnect {
            self.socket.flush().await?;
        }
        Ok(())
    }
}

pub trait N: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T> N for T where T: AsyncRead + AsyncWrite + Unpin + Send {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Disconnect, DisconnectReasonCode, v4::V4, v5::V5};
    use tokio::time::timeout;

    #[tokio::test(start_paused = true)]
    async fn cancelled_read_preserves_partial_frame_and_keepalive_deadline() {
        check_deadline(V4).await;
        check_deadline(V5).await;
    }

    async fn check_deadline(protocol: impl Protocol) {
        let (socket, mut peer) = tokio::io::duplex(64);
        let mut network = Network::new(Box::new(socket), 1024, 16, protocol);
        network.set_keepalive(2);
        peer.write_all(&[0xc0]).await.unwrap();
        assert!(
            timeout(Duration::from_secs(1), network.read())
                .await
                .is_err()
        );
        peer.write_all(&[0]).await.unwrap();
        assert!(matches!(network.read().await, Ok(Packet::PingReq(_))));

        // Outgoing traffic can cancel the read branch of select repeatedly.
        let last_packet = tokio::time::Instant::now();
        assert!(
            timeout(Duration::from_secs(2), network.read())
                .await
                .is_err()
        );
        assert!(matches!(network.read().await, Err(Error::KeepAlive)));
        assert_eq!(last_packet.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn late_ping_cannot_restart_an_expired_keepalive() {
        for cancelled in [false, true] {
            check_late_ping(V4, cancelled).await;
            check_late_ping(V5, cancelled).await;
        }
    }

    async fn check_late_ping(protocol: impl Protocol, cancelled: bool) {
        let (socket, mut peer) = tokio::io::duplex(64);
        let mut network = Network::new(Box::new(socket), 1024, 16, protocol);
        network.set_keepalive(2);
        peer.write_all(&[0xc0]).await.unwrap();
        let mut read = Box::pin(network.read());
        assert!(timeout(Duration::from_secs(1), &mut read).await.is_err());
        if cancelled {
            drop(read);
            tokio::time::advance(Duration::from_secs(3)).await;
            peer.write_all(&[0]).await.unwrap();
            assert!(matches!(network.read().await, Err(Error::KeepAlive)));
        } else {
            // Both the timer and the last byte are ready at the next poll.
            tokio::time::advance(Duration::from_secs(3)).await;
            peer.write_all(&[0]).await.unwrap();
            assert!(matches!(read.await, Err(Error::KeepAlive)));
        }
    }

    #[tokio::test]
    async fn connack_flushes_before_the_link_starts() {
        let (socket, mut peer) = tokio::io::duplex(64);
        let mut network = Network::new(Box::new(tokio::io::BufStream::new(socket)), 1024, 16, V4);
        let ack = protocol::ConnAck {
            session_present: false,
            code: protocol::ConnectReturnCode::Success,
        };
        network
            .write_connack(ack, None, Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        let packet = timeout(Duration::from_secs(1), peer.read_u32())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(packet, 0x20020000);
    }

    #[tokio::test]
    async fn final_disconnect_flushes_a_buffered_transport() {
        let (socket, mut peer) = tokio::io::duplex(64);
        let socket = tokio::io::BufStream::new(socket);
        let mut network = Network::new(Box::new(socket), 1024, 16, V5);
        let disconnect = Disconnect {
            reason_code: DisconnectReasonCode::TopicAliasInvalid,
        };

        network
            .writev(VecDeque::from([Packet::Disconnect(disconnect, None)]))
            .await
            .unwrap();
        drop(network);

        let mut received = Vec::new();
        timeout(Duration::from_secs(1), peer.read_to_end(&mut received))
            .await
            .expect("transport did not close")
            .unwrap();
        assert_eq!(received, [0xe0, 1, 0x94]);
    }

    #[test]
    fn disconnect_ends_the_batch_even_with_more_bytes_buffered() {
        let (socket, _peer) = tokio::io::duplex(64);
        let mut network = Network::new(Box::new(socket), 1024, 16, V4);
        // PINGREQ, DISCONNECT, and a frame that must never be processed.
        network.read.extend_from_slice(&[0xc0, 0, 0xe0, 0, 0xc0, 0]);
        let mut packets = VecDeque::new();
        assert_eq!(network.readv(&mut packets).unwrap(), 2);
        assert!(matches!(packets.back(), Some(Packet::Disconnect(..))));
        assert_eq!(&network.read[..], &[0xc0, 0]);
    }
}
