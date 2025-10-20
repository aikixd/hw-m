use std::time::Duration;

use alloy::network::Ethereum;
use alloy::providers::Provider;
use alloy::providers::ProviderBuilder;
use alloy::providers::WsConnect;
use alloy::pubsub::SubResultStream;
use alloy::rpc::types::Filter;
use alloy::rpc::types::Log;
use tokio_stream::StreamExt;

pub(crate) struct Connection 
{
    rpc_url: String,
    contract: alloy::primitives::Address,

    provider: Option<Box<dyn Provider<Ethereum>>>,
    stream: Option<SubResultStream<Log>>,
}

impl Connection 
{
    pub fn new(rpc_url: String, contract: alloy::primitives::Address) -> Self {
        Self {
            rpc_url,
            contract,
            provider: None,
            stream: None,
        }
    }

    /// Connect assumes that there is  either no existing connection or that the existing connection is dead.
    pub async fn connect(&mut self) -> Result<(), NetworkError> {
        println!("Connecting to {}", self.rpc_url);
        let ws = WsConnect::new(self.rpc_url.as_str());

        let provider = ProviderBuilder::new()
            .connect_ws(ws)
            .await
            .map_err(|e| NetworkError::ConnectionError(format!("ws connect failed: {e}")))?;

        let filter = Filter::new()
            .address(self.contract)
            .event("Transfer(address,address,uint256)")
            .from_block(alloy::eips::BlockNumberOrTag::Latest);

        let sub = provider
            .subscribe_logs(&filter)
            .await
            .map_err(|e| NetworkError::SubscriptionError(format!("subscribe_logs failed: {e}")))?;


        let stream = sub.into_result_stream();

        self.provider = Some(Box::new(provider));
        self.stream = Some(stream);

        println!("Connected and subscribed to logs for contract {}", self.contract);

        Ok(())
    }

    pub async fn next(&mut self) -> Result<Option<Log>, NetworkError> {

        if let Some(stream) = &mut self.stream {
            return match stream.next().await {
                Some(Ok(log)) => { Ok(Some(log)) },
                Some(Err(e)) => { Err(NetworkError::SubscriptionError(format!("stream error: {e}"))) },
                None => { Ok(None) },
            };
        }

        Err(NetworkError::ConnectionError("no active stream".to_string()))
    }

    pub(crate) fn drop(&mut self) {
        self.provider.take();
        self.stream.take();
    }
}

#[derive(Debug, Clone)]
pub(crate) enum NetworkError {
    ConnectionError(String),
    ProviderError(String),
    SubscriptionError(String),
}

pub(crate) struct Backoff {
    current: Duration,
    factor: f64,
    max_delay: Duration,
    limit: Option<usize>, // None = retry forever
}

impl Backoff {
    pub fn new(initial: u64, cap: u64) -> Self {
        Self {
            current: Duration::from_millis(initial),
            factor: 2.0, // Can take from config if needed
            max_delay: Duration::from_millis(cap),
            limit: None,
        }
    }

    async fn sleep(&mut self) -> () {
        tokio::time::sleep(self.current).await;
        let next = (self.current.as_millis() as f64 * self.factor) as u64;
        self.current = Duration::from_millis(std::cmp::min(next, self.max_delay.as_millis() as u64));
    }

    pub async fn attempt<T, E, F>(&mut self, mut op: F) -> Result<T, E>
    where
        F: AsyncFnMut(usize) -> Result<T, E>
    {
        let mut attempts = 1usize;

        loop {
            println!("Backoff attempt {}", attempts);

            match op(attempts).await {
                Ok(val) => {
                    return Ok(val);
                }
                Err(err) => {
                    if let Some(limit) = self.limit {
                        if attempts >= limit {
                            return Err(err);
                        }
                    }

                    self.sleep().await;
                    attempts += 1;
                }
            }
        }
    }
}

