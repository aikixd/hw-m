mod app;
mod config;
mod network;

use tokio::signal;

#[tokio::main]
async fn main() -> Result<(), String> {
    println!("Starting listener...");

    let config = config::Config::init()?;

    let cnn = network::Connection::new(
        config.net_url,
        alloy::primitives::Address::parse_checksummed(&config.address, None)
            .map_err(|_| "Invalid address.")?
    );

    tokio::select! {
        _ = app::run(cnn) => {
            println!("Application has exited.");
        },
        _ = signal::ctrl_c() => {
            println!("SIGTERM");
        }
    }

    Ok(())
}

