const ADDRESS: &str = "0x1c7D4B196Cb0C7B01d743Fbc6116a902379C7238";

pub(super) struct Config {
    pub net_url: String,
    pub address: String,
}

impl Config {
    pub fn init() -> Result<Self, String> {
        let net_url = std::env::var("RPC_URL")
            .map_err(|_| "No RPC_URL provided.".to_string())?;

        let address = ADDRESS.to_string();

        Ok(Self { net_url, address })
    }
}

