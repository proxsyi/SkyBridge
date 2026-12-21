//! Regression test for data that arrives on a negotiated stream before it is opened.
use anyhow::{ensure, Result};
use bytes::Bytes;
use std::{sync::Arc, time::Duration};
use tokio::net::UdpSocket;
use webrtc::{
    data::data_channel::{Config, DataChannel},
    sctp::association::{Association, Config as Peer},
};

fn peer(socket: UdpSocket) -> Peer {
    Peer {
        net_conn: Arc::new(socket),
        max_receive_buffer_size: 0,
        max_message_size: 65_536,
        name: String::new(),
        remote_port: 5000,
        local_port: 5000,
    }
}

/// Connected sender and receiver. The receiver reserves negotiated stream 0.
async fn connect() -> Result<(Arc<Association>, Arc<Association>)> {
    let a = UdpSocket::bind("127.0.0.1:0").await?;
    let b = UdpSocket::bind("127.0.0.1:0").await?;
    a.connect(b.local_addr()?).await?;
    b.connect(a.local_addr()?).await?;
    let (sender, receiver) = tokio::try_join!(
        Association::server(peer(a)),
        Association::client_with_preopened_streams(peer(b), &[0, 0])
    )?;
    Ok((Arc::new(sender), Arc::new(receiver)))
}

fn channel() -> Config {
    Config {
        negotiated: true,
        max_message_size: 65_536,
        ..Default::default()
    }
}

#[tokio::test]
async fn early_message_on_reserved_stream_survives_open() -> Result<()> {
    let (sender, receiver) = connect().await?;
    let message = Bytes::from_static(br#"{"type":"session.created"}"#);
    let tx = DataChannel::dial(&sender, 0, channel()).await?;
    tx.write_data_channel(&message, true).await?;
    // The receiver must not surface the reserved stream as a new incoming channel.
    let accepted = tokio::time::timeout(Duration::from_millis(200), receiver.accept_stream()).await;
    ensure!(accepted.is_err(), "reserved stream reached the accept loop");

    let rx = DataChannel::dial(&receiver, 0, channel()).await?;
    let mut buf = [0; 128];
    let (n, is_text) =
        tokio::time::timeout(Duration::from_secs(5), rx.read_data_channel(&mut buf)).await??;
    ensure!(is_text && buf[..n] == message[..]);
    Ok(())
}

#[tokio::test]
async fn closing_before_open_drops_the_reservation() -> Result<()> {
    let (_sender, receiver) = connect().await?;
    receiver.close().await?;
    // The association may close before the channel opens. Opening it must not panic.
    let _ = DataChannel::dial(&receiver, 0, channel()).await;
    Ok(())
}
