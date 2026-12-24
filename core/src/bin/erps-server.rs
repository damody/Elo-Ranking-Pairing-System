use erps::{
    config::PlayerAuth,
    grpc::{
        serve, serve_with_validator, serve_with_validators, DeviceTokenValidator,
        StaticServerTokenValidator, StaticTokenValidator, TokenValidator,
    },
};
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if matches!(args.first().map(String::as_str), Some("-h" | "--help")) {
        println!(
            "ERPS matchmaking server\n\nUsage: erps-server [CONFIG_PATH]\n\nEnvironment:\n  ERPS_LISTEN                 Listen address (default 127.0.0.1:50051)\n  ERPS_AUTH_TOKEN_MAP         Player token-to-UUID JSON object content\n  ERPS_SERVER_AUTH_TOKEN_MAP  Game-server token-to-UUID JSON object content\n\nA player token map also needs a server token map. With player_auth = \"device\" in the configuration only the server map is needed. Start production from a protected copy of erps/config/production.example.toml."
        );
        return Ok(());
    }
    if args.len() > 1 {
        anyhow::bail!("expected at most one CONFIG_PATH; use --help for usage");
    }
    let config = args
        .first()
        .map(erps::ErpsConfig::load)
        .transpose()?
        .unwrap_or_default();
    config.validate()?;
    let address = std::env::var("ERPS_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:50051".into())
        .parse()?;
    let auth_maps = (
        std::env::var("ERPS_AUTH_TOKEN_MAP").ok(),
        std::env::var("ERPS_SERVER_AUTH_TOKEN_MAP").ok(),
    );
    if auth_maps.0.is_some() && auth_maps.1.is_none() {
        anyhow::bail!("ERPS_AUTH_TOKEN_MAP also needs ERPS_SERVER_AUTH_TOKEN_MAP");
    }
    println!("ERPS listening on {address}");
    if config.state_path.is_none() {
        eprintln!("WARNING: state_path is not set; ratings and running matches are lost on exit");
    }
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let (players, servers) = auth_maps;
    let servers = servers
        .map(|text| StaticServerTokenValidator::from_json(&text))
        .transpose()?;
    let players: Option<Arc<dyn TokenValidator>> = match (players, config.player_auth) {
        (Some(text), _) => Some(Arc::new(StaticTokenValidator::from_json(&text)?)),
        (None, PlayerAuth::Device) => Some(Arc::new(DeviceTokenValidator)),
        (None, PlayerAuth::Development) => None,
    };
    match (players, servers) {
        (Some(players), Some(servers)) => {
            serve_with_validators(address, config, players, Arc::new(servers), shutdown).await
        }
        (Some(players), None) => serve_with_validator(address, config, players, shutdown).await,
        (None, None) => serve(address, config, shutdown).await,
        (None, Some(_)) => anyhow::bail!(
            "ERPS_SERVER_AUTH_TOKEN_MAP needs ERPS_AUTH_TOKEN_MAP or player_auth = \"device\""
        ),
    }
}
