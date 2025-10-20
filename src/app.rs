use std::time::Duration;

use crate::network::{Backoff, Connection, NetworkError};
use alloy::{sol, sol_types::SolEvent};
use tokio::time::sleep;

pub(crate) async fn run(mut cnn: Connection) -> Result<(), String> {
    println!("App is running...");

    cnn.connect().await.map_err(|x| format!("Coulnd't connect {:?}", x))?;

    loop {
        match cnn.next().await {
            Ok(log) => {
                match log {
                    None => {
                        sleep(Duration::from_secs(5)).await;
                        continue;
                    },
                    Some(log) => {
                        let event = Transfer::decode_log_data(&log.data())
                            .map_err(|e| format!("Failed to decode event: {e}"))?;

                        println!("Received event: {} -> {} : {}", event.from, event.to, event.value);
                    },
                }
            }
            Err(e) => {
                eprintln!("Error receiving event: {:?}", e);

                match e {
                    NetworkError::ConnectionError(x) => {
                        println!("Attempting to reconnect...");

                        Backoff::new(500, 30_000).attempt(async |_| {
                            let r = cnn.connect().await;
                            r.inspect_err(|x| println!("Reconnect failed: {:?}", x))
                        }).await.map_err(|_| format!("Couldn't connect: {x}"))?;

                        println!("Reconnected successfully.");
                    },
                    NetworkError::ProviderError(x) => {
                        // Parsing error, likely unrecoverable
                        Err(format!("Provider error: {x}"))?;
                    },
                    NetworkError::SubscriptionError(_) => {
                        println!("Subscription error occurred.");

                        // We'll drop and reconnect
                        cnn.drop();
                    }
                }
            }
        }
    }
}


sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

