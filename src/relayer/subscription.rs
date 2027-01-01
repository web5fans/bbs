use atrium_api::com::atproto::sync::subscribe_repos::Commit;
use color_eyre::{Result, eyre::eyre};
use futures::{SinkExt, StreamExt};
use std::future::Future;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

use crate::relayer::stream::Frame;

#[trait_variant::make(HttpService: Send)]
pub trait Subscription {
    async fn next(&mut self) -> Option<Result<Frame>>;
}

pub trait CommitHandler {
    fn handle_commit(&self, commit: &Commit) -> impl Future<Output = Result<()>>;
}

pub(crate) struct RepoSubscription {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl RepoSubscription {
    /// Connect to the relay's firehose. When `cursor` is given (the last
    /// processed sequence number), the relay replays the events written
    /// since then before switching to live delivery, so records created
    /// while we were away are not lost.
    pub async fn new(relayer: &str, cursor: Option<i64>) -> Result<Self> {
        let url = match cursor {
            Some(seq) if seq > 0 => {
                let sep = if relayer.contains('?') { '&' } else { '?' };
                format!("{relayer}{sep}cursor={seq}")
            }
            _ => relayer.to_string(),
        };
        let (stream, _) = connect_async(&url).await?;
        info!("Connected to relayer at {url}");
        Ok(RepoSubscription { stream })
    }

    pub async fn run(&mut self, handler: impl CommitHandler) -> Result<()> {
        // Wait for the next frame, but never block forever: after 30 seconds
        // of silence we send a keepalive ping instead. A dead connection
        // surfaces as a failed ping write, a read error, or a stream end —
        // all of which return from here so the caller reconnects. Previously
        // this loop swallowed stream ends (the `if let Some` simply looped
        // again) and could block forever on a half-open TCP connection,
        // which froze the cache silently for days in production.
        const PROBE_INTERVAL: Duration = Duration::from_secs(30);
        loop {
            match tokio::time::timeout(PROBE_INTERVAL, self.stream.next()).await {
                Ok(Some(Ok(Message::Binary(data)))) => {
                    match Frame::try_from(data.iter().as_slice())? {
                        Frame::Message(Some(t), message) if t.as_str() == "#commit" => {
                            let commit = serde_ipld_dagcbor::from_reader(message.body.as_slice())?;

                            if let Err(err) = handler.handle_commit(&commit).await {
                                error!("FAILED: {err:?}");
                            }
                        }
                        Frame::Message(Some(t), _) => debug!("firehose frame: {t}"),
                        Frame::Message(None, _) => (),
                        Frame::Error(_) => {
                            error!("received error frame");
                            return Ok(());
                        }
                    }
                }
                Ok(Some(Ok(Message::Ping(payload)))) => {
                    let _ = self.stream.send(Message::Pong(payload)).await;
                }
                Ok(Some(Ok(Message::Pong(_)))) => (),
                // Stream ended (server closed or EOF): return so the caller
                // reconnects instead of spinning on a dead stream.
                Ok(Some(Ok(Message::Close(_)))) | Ok(None) => return Ok(()),
                Ok(Some(Err(e))) => return Err(eyre!("firehose read error: {e}")),
                Ok(Some(Ok(_))) => (),
                // No frame for PROBE_INTERVAL: send a keepalive ping. If the
                // connection is dead the write (or a later read) fails and
                // we return, triggering the reconnect loop in main.
                Err(_) => {
                    if let Err(e) = self.stream.send(Message::Ping(Vec::new().into())).await {
                        return Err(eyre!("firehose keepalive failed: {e}"));
                    }
                }
            }
        }
    }
}

impl Subscription for RepoSubscription {
    async fn next(&mut self) -> Option<Result<Frame>> {
        match self.stream.next().await {
            Some(Ok(Message::Binary(data))) => Some(Frame::try_from(data.iter().as_slice())),
            Some(Ok(_)) | None => None,
            Some(Err(e)) => Some(Err(eyre!(e))),
        }
    }
}
