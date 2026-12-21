//! The QFTF protocol, shared by the desktop app (`qftf`) and the web app
//! ([qftf-web](https://github.com/cibyr/qftf-web/)).
//!
//! There are three parties, each with an iroh [`Endpoint`]:
//!
//! * The **sender** describes its file in a [`FileTransfer`], shows it as a QR
//!   code ([`tx_url`]), and waits for someone who knows the token
//!   ([`wait_for_receiver`], then [`Upload::send`]).
//! * The **receiver** shows its address as a QR code ([`rx_url`]) and waits to
//!   be told about a transfer ([`wait_for_transfer`]). It then connects to the
//!   sender, presents the token, and reads the file ([`Download::receive`]).
//! * The **initiator** (the web app) scans both codes and passes the sender's
//!   `FileTransfer` to the receiver ([`initiate`]). No file data goes through it.
//!
//! Changing the constants here, the JSON form of [`FileTransfer`], or the order
//! of events on the wire is a breaking protocol change.

use anyhow::{Context, Result, bail, ensure};
use iroh::endpoint::{Connection, ConnectionError, RecvStream, SendStream, StoppedError, VarInt};
use iroh::{Endpoint, EndpointAddr};
use n0_future::time::{Duration, timeout};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use std::io;
use std::mem::MaybeUninit;
use std::path::Path;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tracing::{info, warn};

pub const ALPN: &[u8] = b"QFTFv0";
pub const MAX_QR_BYTES: usize = 2953;
pub const TX_PREFIX: &str = "qftf-tx:";
pub const RX_PREFIX: &str = "qftf-rx:";

/// Connection close code meaning "the transfer is complete". Code 0 is what a
/// peer sends when it just goes away.
pub const TRANSFER_OK: u32 = 1;

/// How long a peer that has connected gets to say what it wants
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the receiver waits for the sender to hang up once it has the file
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// What has to be escaped in the URL fragment so that it survives a phone's
/// idea of where a link ends and the web app's `decodeURIComponent`. JSON
/// punctuation is left alone, which keeps the QR codes small.
const FRAGMENT: &AsciiSet = &CONTROLS.add(b' ').add(b'%');

/// Everything the receiver needs to know to fetch a file from the sender
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileTransfer {
    /// Address of the sender
    pub addr: EndpointAddr,
    /// Name of the file to transfer
    pub name: String,
    /// File size in bytes
    pub size: u64,
    /// Random 8 bytes
    pub token: [u8; 8],
}

impl FileTransfer {
    /// The file's name, if it is safe to create in a directory of the
    /// receiver's choosing. The sender gets to name the file, but not to
    /// decide where it goes.
    pub fn file_name(&self) -> Result<&Path> {
        let path = Path::new(&self.name);
        ensure!(
            path.file_name() == Some(path.as_os_str()),
            "{:?} is not a plain file name",
            self.name
        );
        Ok(path)
    }
}

/// The URL for the sender's QR code
pub fn tx_url(url_prefix: &str, transfer: &FileTransfer) -> Result<String> {
    Ok(url(
        url_prefix,
        TX_PREFIX,
        &serde_json::to_string(transfer)?,
    ))
}

/// The URL for the receiver's QR code
pub fn rx_url(url_prefix: &str, addr: &EndpointAddr) -> Result<String> {
    Ok(url(url_prefix, RX_PREFIX, &serde_json::to_string(addr)?))
}

fn url(url_prefix: &str, code_prefix: &str, json: &str) -> String {
    let json = utf8_percent_encode(json, FRAGMENT);
    format!("{url_prefix}#{code_prefix}{json}")
}

/// The initiator's part: tell the receiver about the sender's transfer.
///
/// The codes are the URL fragments from the two QR codes, percent-decoded and
/// without the `#`.
pub async fn initiate(endpoint: &Endpoint, txcode: &str, rxcode: &str) -> Result<()> {
    let tx_json = txcode
        .strip_prefix(TX_PREFIX)
        .context("TXCODE must start with qftf-tx:")?;

    let rx_json = rxcode
        .strip_prefix(RX_PREFIX)
        .context("RXCODE must start with qftf-rx:")?;
    let rx_addr: EndpointAddr = serde_json::from_str(rx_json).context("couldn't parse rx json")?;

    //  * connect to receiver's endpoint, send FT json
    info!("Connecting to receiver");
    let connection = endpoint.connect(rx_addr, ALPN).await?;
    info!("Connected!");
    let mut s = connection.open_uni().await?;
    s.write_all(tx_json.as_bytes()).await?;
    s.finish()?;
    s.stopped().await?;
    Ok(())
}

/// Wait for the next peer to connect to us
async fn accept(endpoint: &Endpoint) -> Result<Connection> {
    loop {
        let incoming = endpoint.accept().await.context("endpoint closed")?;
        match incoming.await {
            Ok(connection) => {
                info!("got connection from {}", connection.remote_id());
                return Ok(connection);
            }
            // if accept fails, we want to continue accepting connections
            Err(cause) => warn!("error accepting connection: {}", cause),
        }
    }
}

/// A receiver that has presented the right token and is waiting for the file
#[derive(Debug)]
pub struct Upload {
    connection: Connection,
    stream: SendStream,
}

/// The sender's part, first half: wait for a receiver that knows `token`.
///
/// Connections that don't present the token are dropped, and we keep waiting.
pub async fn wait_for_receiver(endpoint: &Endpoint, token: &[u8; 8]) -> Result<Upload> {
    async fn read_token(connection: &Connection) -> Result<(SendStream, [u8; 8])> {
        let (stream, mut r) = connection.accept_bi().await?;
        let mut buf = [0u8; 8];
        r.read_exact(&mut buf).await?;
        Ok((stream, buf))
    }

    loop {
        let connection = accept(endpoint).await?;
        match timeout(HANDSHAKE_TIMEOUT, read_token(&connection)).await {
            Ok(Ok((stream, presented))) if presented == *token => {
                return Ok(Upload { connection, stream });
            }
            Ok(Ok(_)) => warn!("rejected connection: invalid token"),
            Ok(Err(cause)) => warn!("rejected connection: {:#}", cause),
            Err(_) => warn!("rejected connection: no token received"),
        }
    }
}

impl Upload {
    /// The sender's part, second half: send the file, and wait until the
    /// receiver has all of it.
    ///
    /// `size` is the size that was advertised in the [`FileTransfer`].
    /// `on_progress` is called with the number of bytes sent so far.
    pub async fn send(
        mut self,
        file: impl AsyncRead + Unpin,
        size: u64,
        on_progress: impl FnMut(u64),
    ) -> Result<()> {
        let bytes_sent = copy_with_progress(file, &mut self.stream, on_progress)
            .await
            .context("sending failed")?;
        ensure!(
            bytes_sent == size,
            "the file changed size while it was being sent"
        );
        self.stream.finish()?;

        // finish() only queues the end of the stream, and closing the
        // connection throws away whatever hasn't been delivered. So wait for
        // the receiver to acknowledge everything, or to say that it's done.
        match self.stream.stopped().await {
            Ok(None) => {}
            Ok(Some(code)) => bail!("receiver stopped the transfer (code {code})"),
            Err(StoppedError::ConnectionLost(ConnectionError::ApplicationClosed(close)))
                if close.error_code == VarInt::from_u32(TRANSFER_OK) => {}
            Err(cause) => return Err(cause).context("receiver went away before it had the file"),
        }
        self.connection
            .close(VarInt::from_u32(TRANSFER_OK), b"done");
        info!("Transfer complete!");
        Ok(())
    }
}

/// A transfer that the initiator has told us about
#[derive(Debug)]
pub struct Download {
    /// What the sender is offering
    pub transfer: FileTransfer,
    /// Kept open until we're done: hanging up on the initiator straight away
    /// could reach it before the acknowledgement of its message does.
    _initiator: Connection,
}

/// The receiver's part, first half: wait for the initiator to supply a
/// [`FileTransfer`].
///
/// Connections that don't supply one are dropped, and we keep waiting.
pub async fn wait_for_transfer(endpoint: &Endpoint) -> Result<Download> {
    async fn read_transfer(connection: &Connection) -> Result<FileTransfer> {
        let mut r = connection.accept_uni().await?;
        let tx_json = r.read_to_end(MAX_QR_BYTES).await?;
        Ok(serde_json::from_slice(&tx_json)?)
    }

    loop {
        let connection = accept(endpoint).await?;
        match timeout(HANDSHAKE_TIMEOUT, read_transfer(&connection)).await {
            Ok(Ok(transfer)) => {
                return Ok(Download {
                    transfer,
                    _initiator: connection,
                });
            }
            Ok(Err(cause)) => warn!("rejected connection: {:#}", cause),
            Err(_) => warn!("rejected connection: no transfer received"),
        }
    }
}

impl Download {
    /// The receiver's part, second half: connect to the sender, present the
    /// token, and write what it sends to `file`.
    ///
    /// `on_progress` is called with the number of bytes received so far.
    pub async fn receive(
        self,
        endpoint: &Endpoint,
        file: impl AsyncWrite + Unpin,
        on_progress: impl FnMut(u64),
    ) -> Result<()> {
        let FileTransfer {
            addr, size, token, ..
        } = self.transfer;

        //  * connect to sender's endpoint, send token
        let connection = endpoint.connect(addr, ALPN).await?;
        info!("Connected!");
        let (mut s, r): (_, RecvStream) = connection.open_bi().await?;
        s.write_all(&token).await?;

        //  * receive the file over the connection
        // Read at most one byte more than we were promised: enough to notice
        // a sender that has more to say, without letting it fill the disk.
        let r = r.take(size.saturating_add(1));
        let bytes_received = copy_with_progress(r, file, on_progress)
            .await
            .context("receiving failed")?;
        ensure!(
            bytes_received == size,
            "expected {size} bytes but the sender sent {}",
            if bytes_received < size {
                format!("only {bytes_received}")
            } else {
                "more".to_string()
            }
        );

        // We have it all. The sender hangs up when it sees that we've
        // acknowledged everything, so give it a moment to do that before we
        // hang up ourselves: a close that overtook the acknowledgements would
        // look like a failure to senders that don't know about TRANSFER_OK.
        timeout(CLOSE_TIMEOUT, connection.closed()).await.ok();
        connection.close(VarInt::from_u32(TRANSFER_OK), b"done");
        info!("Transfer complete!");
        Ok(())
    }
}

/// Copy data from a reader to a writer with progress callbacks
///
/// Similar to `tokio::io::copy`, but calls the provided callback function
/// whenever a chunk of data is copied, providing the total bytes copied so far.
///
/// # Parameters
/// * `reader` - The source implementing AsyncRead
/// * `writer` - The destination implementing AsyncWrite
/// * `on_progress` - A callback function that takes the total bytes copied so far
///
/// # Returns
/// The total number of bytes copied
pub async fn copy_with_progress<R, W, F>(
    mut reader: R,
    mut writer: W,
    mut on_progress: F,
) -> io::Result<u64>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    F: FnMut(u64),
{
    let buf_size = 8 * 1024; // 8KB buffer
    let mut buffer = vec![MaybeUninit::uninit(); buf_size];
    let mut total_bytes = 0;

    loop {
        let mut read_buf = tokio::io::ReadBuf::uninit(&mut buffer);
        reader.read_buf(&mut read_buf).await?;
        let filled = read_buf.filled();
        let bytes_read = filled.len();
        if bytes_read == 0 {
            break;
        }

        writer.write_all(filled).await?;
        total_bytes += bytes_read as u64;

        // Call the progress callback with the current total
        on_progress(total_bytes);
    }

    writer.flush().await?;
    Ok(total_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::endpoint::presets;
    use iroh::{RelayMode, SecretKey, TransportAddr};
    use rustls::NamedGroup;
    use rustls::crypto::{CryptoProvider, aws_lc_rs};
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Arc;

    #[tokio::test]
    async fn copy_with_progress_copies_all_bytes_and_reports_progress() {
        let data: Vec<u8> = (0..50_000u32).map(|i| i as u8).collect();
        let mut output = Vec::new();
        let mut updates = Vec::new();

        let copied = copy_with_progress(&data[..], &mut output, |total| updates.push(total))
            .await
            .unwrap();

        // All bytes copied, output is byte-identical to the input.
        assert_eq!(copied, data.len() as u64);
        assert_eq!(output, data);

        // The input is larger than the 8KB buffer, so progress is reported in
        // multiple chunks that increase monotonically and end at the total.
        assert!(updates.len() > 1, "expected multiple progress updates");
        assert!(updates.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(*updates.last().unwrap(), data.len() as u64);
    }

    fn example_transfer(name: &str) -> FileTransfer {
        FileTransfer {
            addr: EndpointAddr::new(SecretKey::from_bytes(&[7; 32]).public()),
            name: name.to_string(),
            size: 12345,
            token: [1, 2, 3, 4, 5, 6, 7, 8],
        }
    }

    #[test]
    fn file_transfer_json_round_trips() {
        // Pins the wire format shared with qft-web: serializing then
        // deserializing a FileTransfer must yield an identical struct.
        let transfer = example_transfer("example.txt");
        let json = serde_json::to_string(&transfer).unwrap();
        let parsed: FileTransfer = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, transfer);
    }

    #[test]
    fn file_transfer_json_is_what_older_versions_wrote() {
        // A FileTransfer in the form that qftf 1.0.0 puts in a QR code
        let json = r#"{"addr":{"id":"ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c","addrs":[{"Relay":"https://usw1-1.relay.n0.iroh.link./"},{"Ip":"192.168.4.24:59323"}]},"name":"example.txt","size":12345,"token":[1,2,3,4,5,6,7,8]}"#;
        let parsed: FileTransfer = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.addr.addrs.len(), 2);
        assert_eq!(serde_json::to_string(&parsed).unwrap(), json);
    }

    #[test]
    fn plain_urls_are_left_alone() {
        // Nothing here needs escaping, so the URL is the same one that
        // versions before the escaping existed would have produced.
        let transfer = example_transfer("example.txt");
        let json = serde_json::to_string(&transfer).unwrap();
        assert_eq!(
            tx_url("https://example.com/", &transfer).unwrap(),
            format!("https://example.com/#qftf-tx:{json}")
        );
        let json = serde_json::to_string(&transfer.addr).unwrap();
        assert_eq!(
            rx_url("https://example.com/", &transfer.addr).unwrap(),
            format!("https://example.com/#qftf-rx:{json}")
        );
    }

    #[test]
    fn awkward_names_survive_the_url() {
        for name in ["50% off.txt", "100%25.txt", "naïve résumé.pdf", "a\tb"] {
            let transfer = example_transfer(name);
            let url = tx_url("https://example.com/", &transfer).unwrap();
            assert!(url.is_ascii() && !url.contains([' ', '\t']), "{url}");

            // What the web app does with it: decodeURIComponent on the fragment
            let (_, fragment) = url.split_once('#').unwrap();
            let code = percent_encoding::percent_decode_str(fragment)
                .decode_utf8()
                .unwrap();
            let json = code.strip_prefix(TX_PREFIX).unwrap();
            assert_eq!(
                serde_json::from_str::<FileTransfer>(json).unwrap(),
                transfer
            );
        }
    }

    #[test]
    fn only_plain_file_names_are_accepted() {
        for good in ["a", "a.txt", "50% off.txt", "..a", "a b"] {
            assert!(example_transfer(good).file_name().is_ok(), "{good:?}");
        }
        for bad in [
            "",
            ".",
            "..",
            "/",
            "/etc/passwd",
            "../a",
            "a/b",
            "a/",
            "a/..",
        ] {
            assert!(example_transfer(bad).file_name().is_err(), "{bad:?}");
        }
    }

    /// An endpoint that only talks to this machine, and how to reach it
    async fn local_endpoint() -> Result<(Endpoint, EndpointAddr)> {
        local_endpoint_with(None).await
    }

    /// `provider` is the crypto to use instead of what the app gets from iroh
    async fn local_endpoint_with(
        provider: Option<CryptoProvider>,
    ) -> Result<(Endpoint, EndpointAddr)> {
        let mut builder = Endpoint::builder(presets::Minimal);
        if let Some(provider) = provider {
            builder = builder.crypto_provider(Arc::new(provider));
        }
        let endpoint = builder
            .relay_mode(RelayMode::Disabled)
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await?;
        let addrs = endpoint
            .bound_sockets()
            .into_iter()
            .filter(SocketAddr::is_ipv4)
            .map(|addr| TransportAddr::Ip((Ipv4Addr::LOCALHOST, addr.port()).into()));
        let addr = EndpointAddr::from_parts(endpoint.id(), addrs);
        Ok((endpoint, addr))
    }

    /// Run a whole transfer between three local endpoints. The sender has
    /// `contents` but advertises `size`. Returns each side's result and what
    /// the receiver wrote.
    async fn run_transfer(
        contents: Vec<u8>,
        size: u64,
    ) -> Result<(Result<()>, Result<()>, Vec<u8>)> {
        let (tx, tx_addr) = local_endpoint().await?;
        let (rx, rx_addr) = local_endpoint().await?;
        let (web, _) = local_endpoint().await?;
        let transfer = FileTransfer {
            addr: tx_addr,
            name: "data.bin".to_string(),
            size,
            token: [9; 8],
        };
        let txcode = format!("{TX_PREFIX}{}", serde_json::to_string(&transfer)?);
        let rxcode = format!("{RX_PREFIX}{}", serde_json::to_string(&rx_addr)?);

        let token = transfer.token;
        let sender = tokio::spawn(async move {
            let result = async {
                let upload = wait_for_receiver(&tx, &token).await?;
                upload.send(&contents[..], size, |_| {}).await
            }
            .await;
            tx.close().await;
            result
        });
        let receiver = tokio::spawn(async move {
            let mut received = Vec::new();
            let result = async {
                let download = wait_for_transfer(&rx).await?;
                assert_eq!(download.transfer, transfer);
                download.receive(&rx, &mut received, |_| {}).await
            }
            .await;
            rx.close().await;
            (result, received)
        });
        initiate(&web, &txcode, &rxcode).await?;

        let limit = Duration::from_secs(30);
        let (received, written) = timeout(limit, receiver).await??;
        let sent = timeout(limit, sender).await??;
        Ok((sent, received, written))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transfers_a_whole_file() -> Result<()> {
        // Big enough that most of it is still queued when the sender finishes writing
        let contents: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        let size = contents.len() as u64;
        let (sent, received, written) = run_transfer(contents.clone(), size).await?;
        sent?;
        received?;
        assert!(written == contents);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transfers_an_empty_file() -> Result<()> {
        let (sent, received, written) = run_transfer(Vec::new(), 0).await?;
        sent?;
        received?;
        assert!(written.is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn both_sides_fail_when_the_file_is_shorter_than_advertised() -> Result<()> {
        let (sent, received, _) = run_transfer(b"hello".to_vec(), 6).await?;
        assert!(sent.is_err());
        assert!(received.is_err());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn both_sides_fail_when_the_file_is_longer_than_advertised() -> Result<()> {
        let (sent, received, written) = run_transfer(vec![1; 100_000], 10).await?;
        assert!(sent.is_err());
        assert!(received.is_err());
        // and the receiver stopped writing as soon as it could tell
        assert!(written.len() <= 11);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sender_ignores_a_wrong_token_and_keeps_waiting() -> Result<()> {
        let (tx, tx_addr) = local_endpoint().await?;
        let (stranger, _) = local_endpoint().await?;
        let (friend, _) = local_endpoint().await?;

        let sender = tokio::spawn(async move {
            let upload = wait_for_receiver(&tx, &[9; 8]).await?;
            upload.send(&b"hello"[..], 5, |_| {}).await
        });

        // Someone who doesn't know the token is turned away...
        let connection = stranger.connect(tx_addr.clone(), ALPN).await?;
        let (mut s, mut r) = connection.open_bi().await?;
        s.write_all(&[0; 8]).await?;
        assert!(r.read_to_end(100).await.is_err());

        // ...and someone who does can still get the file afterwards.
        let connection = friend.connect(tx_addr, ALPN).await?;
        let (mut s, mut r) = connection.open_bi().await?;
        s.write_all(&[9; 8]).await?;
        assert_eq!(r.read_to_end(100).await?, b"hello");
        connection.close(VarInt::from_u32(TRANSFER_OK), b"done");
        timeout(Duration::from_secs(30), sender).await???;
        Ok(())
    }

    /// What 1.0.0 and earlier have: no post-quantum key exchange
    fn classical_only() -> Option<CryptoProvider> {
        let mut provider = aws_lc_rs::default_provider();
        provider
            .kx_groups
            .retain(|group| group.name() != NamedGroup::X25519MLKEM768);
        Some(provider)
    }

    /// A peer that will do the post-quantum key exchange or nothing
    fn post_quantum_only() -> Option<CryptoProvider> {
        let mut provider = aws_lc_rs::default_provider();
        provider.kx_groups = vec![aws_lc_rs::kx_group::X25519MLKEM768];
        Some(provider)
    }

    /// What the app has
    const OURS: Option<CryptoProvider> = None;

    /// Whether a client and a server with these providers can talk
    async fn can_connect(
        client: Option<CryptoProvider>,
        server: Option<CryptoProvider>,
    ) -> Result<bool> {
        let (client, _) = local_endpoint_with(client).await?;
        let (server, server_addr) = local_endpoint_with(server).await?;
        let accepting = tokio::spawn(async move {
            let connection = accept(&server).await?;
            let mut stream = connection.accept_uni().await?;
            stream.read_to_end(100).await?;
            anyhow::Ok(())
        });

        let attempt = async {
            let connection = client.connect(server_addr, ALPN).await?;
            let mut stream = connection.open_uni().await?;
            stream.write_all(b"hello").await?;
            stream.finish()?;
            stream.stopped().await?;
            anyhow::Ok(())
        };
        let connected = matches!(timeout(Duration::from_secs(10), attempt).await, Ok(Ok(())));
        if connected {
            timeout(Duration::from_secs(30), accepting).await???;
        } else {
            accepting.abort();
        }
        Ok(connected)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn connections_use_the_post_quantum_key_exchange() -> Result<()> {
        // We offer it, and we accept it
        assert!(can_connect(OURS, post_quantum_only()).await?);
        assert!(can_connect(post_quantum_only(), OURS).await?);
        // The test means something: without it on one side, that peer is stuck
        assert!(!can_connect(classical_only(), post_quantum_only()).await?);
        assert!(!can_connect(post_quantum_only(), classical_only()).await?);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn older_versions_can_still_connect() -> Result<()> {
        assert!(can_connect(OURS, classical_only()).await?);
        assert!(can_connect(classical_only(), OURS).await?);
        Ok(())
    }
}
