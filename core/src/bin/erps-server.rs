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
            "ERPS matchmaking server\n\nUsage: erps-server [CONFIG_PATH]\n       erps-server --new-key email|password CONFIG_PATH\n       erps-server --lan-test FOLDER [lan|ADDRESS][:PORT]\n\n--new-key puts a new key into the accounts key file; it is used from the next start on.\n--lan-test runs an encrypted server for this computer and its local network only. Certificates, accounts and mails are kept in the folder.\n\nEnvironment:\n  ERPS_LISTEN                 Listen address (default 127.0.0.1:50051)\n  ERPS_AUTH_TOKEN_MAP         Player token-to-UUID JSON object content\n  ERPS_SERVER_AUTH_TOKEN_MAP  Game-server token-to-UUID JSON object content\n\nA player token map also needs a server token map. With player_auth = \"device\" in the configuration only the server map is needed. Start production from a protected copy of erps/config/production.example.toml."
        );
        return Ok(());
    }
    #[cfg(feature = "log")]
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_writer(std::io::stderr)
        .init();
    #[cfg(feature = "accounts")]
    if args.first().map(String::as_str) == Some("--new-key") {
        return new_key(&args[1..]);
    }
    #[cfg(feature = "accounts")]
    if args.first().map(String::as_str) == Some("--lan-test") {
        return lan_test(&args[1..]).await;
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
    let address: std::net::SocketAddr = std::env::var("ERPS_LISTEN")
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
    if players.is_none() && config.player_auth == PlayerAuth::Account {
        #[cfg(feature = "accounts")]
        {
            let servers = servers.map(|servers| Arc::new(servers) as _);
            return serve_accounts(address, config, servers, shutdown).await;
        }
        #[cfg(not(feature = "accounts"))]
        anyhow::bail!("player_auth = \"account\" needs a build with --features accounts");
    }
    let players: Option<Arc<dyn TokenValidator>> = match (players, config.player_auth) {
        (Some(text), _) => Some(Arc::new(StaticTokenValidator::from_json(&text)?)),
        (None, PlayerAuth::Device) => Some(Arc::new(DeviceTokenValidator)),
        (None, PlayerAuth::Development | PlayerAuth::Account) => None,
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

/// Says where the files are, never what is in them.
#[cfg(feature = "accounts")]
async fn lan_test(args: &[String]) -> anyhow::Result<()> {
    use anyhow::Context;
    let (folder, address) = match args {
        [folder] => (folder, "lan"),
        [folder, address] => (folder, address.as_str()),
        _ => anyhow::bail!("expected: --lan-test FOLDER [lan|ADDRESS][:PORT]"),
    };
    let address = erps::lan::address(address)?;
    let ip = *address.ip();
    // Port 0 lets the system choose, so ask what it became.
    let listener = std::net::TcpListener::bind(address)
        .with_context(|| format!("cannot listen on {address}"))?;
    let address = listener.local_addr()?;
    let setup = erps::lan::setup(folder.as_ref(), ip)?;
    println!("ERPS test server for the local network: https://{address}");
    println!("Root certificate for clients: {}", setup.root.display());
    println!(
        "Secret of the match hosts:    {}",
        setup.host_secret.display()
    );
    println!("Class of the match hosts:     {}", erps::lan::HOST_CLASS);
    println!("Mails with sign-up codes:     {}", setup.mails.display());
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let (config, hosts) = (setup.config, Arc::new(setup.hosts));
    serve_accounts(listener, config, Some(hosts), shutdown).await
}
#[cfg(feature = "accounts")]
fn new_key(args: &[String]) -> anyhow::Result<()> {
    use erps_accounts::keys::{Keys, Kind};
    let [kind, config] = args else {
        anyhow::bail!("expected: --new-key email|password CONFIG_PATH");
    };
    let kind = match kind.as_str() {
        "email" => Kind::Email,
        "password" => Kind::Password,
        _ => anyhow::bail!("the kind of key is email or password"),
    };
    let config = erps::ErpsConfig::load(config)?;
    let Some(path) = config.accounts_key_path else {
        anyhow::bail!("accounts_key_path is not set");
    };
    Keys::renew(path.as_ref(), kind)?;
    println!("New {} key added. Back up the key file, then restart the server. Keep the older keys until the server no longer reports accounts that need them.", kind.name());
    Ok(())
}
#[cfg(feature = "accounts")]
async fn serve_accounts(
    listen: impl Into<erps::grpc::Listen>,
    config: erps::ErpsConfig,
    servers: Option<Arc<dyn erps::grpc::ServerTokenValidator>>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    use erps::grpc::DevelopmentTokenValidator;
    use erps_accounts::{
        mail::{Mailer, Outbox},
        Accounts,
    };
    let servers = match servers {
        Some(servers) => servers,
        None if config.allow_development_plaintext && config.tls_certificate_path.is_none() => {
            Arc::new(DevelopmentTokenValidator)
        }
        None => anyhow::bail!("ERPS_SERVER_AUTH_TOKEN_MAP is required"),
    };
    let mailer = config.mail_outbox_path.as_ref().map(|path| {
        eprintln!("WARNING: mails with codes are written to a file, not sent");
        Arc::new(Outbox::new(path)) as Arc<dyn Mailer>
    });
    if mailer.is_none() {
        eprintln!("WARNING: no mail service; sign-up and password reset are closed");
    }
    let path = |path: &Option<String>| std::path::PathBuf::from(path.clone().unwrap_or_default());
    let accounts = Accounts::open(
        &path(&config.accounts_path),
        &path(&config.accounts_key_path),
        mailer,
        erps_accounts::Settings {
            mails_per_day: config.mails_per_day,
            cost: erps_accounts::password::Cost {
                memory_kib: config.password_memory_kib,
                passes: config.password_passes,
            },
        },
    )?;
    erps::grpc::serve_with_accounts(listen, config, Arc::new(accounts), servers, shutdown).await
}
