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
            "ERPS matchmaking server\n\nUsage: erps-server [CONFIG_PATH]\n       erps-server --new-key email|password|backup CONFIG_PATH\n       erps-server --check-backup BACKUP CONFIG_PATH\n       erps-server --restore-backup BACKUP CONFIG_PATH\n       erps-server --check-names LIST\n       erps-server --lan-test FOLDER [lan|ADDRESS][:PORT] [--practice] [--bots-after SECONDS]\n\n--new-key puts a new key into the accounts or backup key file; it is used from the next start on.\n--check-backup opens a backup completely and writes nothing.\n--restore-backup writes the accounts and ratings of a backup to the paths of the configuration. Stop the server and move the present files away first; it replaces nothing.\n--check-names reads names from the standard input, one per line, and prints those that LIST refuses.\n--lan-test runs an encrypted server for this computer and its local network only. Certificates, accounts and mails are kept in the folder. With --practice nobody loses credit, and matches of the last run are over. --bots-after changes the 60 seconds after which bots fill a match.\n\nEnvironment:\n  ERPS_LISTEN                 Listen address (default 127.0.0.1:50051)\n  ERPS_AUTH_TOKEN_MAP         Player token-to-UUID JSON object content\n  ERPS_SERVER_AUTH_TOKEN_MAP  Game-server token-to-UUID JSON object content\n\nA player token map also needs a server token map. With player_auth = \"device\" in the configuration only the server map is needed. Start production from a protected copy of erps/config/production.example.toml."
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
    if let Some(command @ ("--check-backup" | "--restore-backup")) =
        args.first().map(String::as_str)
    {
        return restore(&args[1..], command == "--restore-backup");
    }
    #[cfg(feature = "accounts")]
    if args.first().map(String::as_str) == Some("--check-names") {
        return check_names(&args[1..]);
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

/// To try a list of blocked names on names that must stay possible.
#[cfg(feature = "accounts")]
fn check_names(args: &[String]) -> anyhow::Result<()> {
    let [path] = args else {
        anyhow::bail!("expected: --check-names LIST");
    };
    anyhow::ensure!(std::path::Path::new(path).is_file(), "{path} is no file");
    let list = erps_accounts::names::Blocklist::open(path.as_ref())?;
    let (mut all, mut refused) = (0, 0);
    for name in std::io::stdin().lines() {
        let name = name?;
        all += 1;
        if list.check(&name).is_err() {
            refused += 1;
            println!("{name}");
        }
    }
    eprintln!("{} words, {all} names, {refused} refused", list.len());
    Ok(())
}
/// Says where the files are, never what is in them.
#[cfg(feature = "accounts")]
async fn lan_test(args: &[String]) -> anyhow::Result<()> {
    use anyhow::Context;
    let (mut practice, mut bots_after, mut given) = (false, None, Vec::new());
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--practice" => practice = true,
            "--bots-after" => {
                let seconds = rest.next().and_then(|text| text.parse().ok());
                bots_after = Some(seconds.context("--bots-after needs a number of seconds")?);
            }
            _ => given.push(arg.clone()),
        }
    }
    let (folder, address) = match &given[..] {
        [folder] => (folder, "lan"),
        [folder, address] => (folder, address.as_str()),
        _ => anyhow::bail!(
            "expected: --lan-test FOLDER [lan|ADDRESS][:PORT] [--practice] [--bots-after SECONDS]"
        ),
    };
    let address = erps::lan::address(address)?;
    let ip = *address.ip();
    // Port 0 lets the system choose, so ask what it became.
    let listener = std::net::TcpListener::bind(address)
        .with_context(|| format!("cannot listen on {address}"))?;
    let address = listener.local_addr()?;
    let mut setup = erps::lan::setup(folder.as_ref(), ip)?;
    if practice {
        setup.practice();
    }
    if let Some(seconds) = bots_after {
        let fill = &mut setup.config.bot_fill;
        fill.after_seconds = seconds;
        fill.join_after_seconds = fill.join_after_seconds.min(seconds);
    }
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
        anyhow::bail!("expected: --new-key email|password|backup CONFIG_PATH");
    };
    if kind == "backup" {
        let Some(path) = erps::ErpsConfig::load(config)?.backup_key_path else {
            anyhow::bail!("backup_key_path is not set");
        };
        erps_accounts::backup::new_key(path.as_ref())?;
        println!("New backup key added. Keep a copy of the file somewhere else, then restart the server. The older keys are needed as long as there are backups made with them.");
        return Ok(());
    }
    let kind = match kind.as_str() {
        "email" => Kind::Email,
        "password" => Kind::Password,
        _ => anyhow::bail!("the kind of key is email, password or backup"),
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
fn restore(args: &[String], write: bool) -> anyhow::Result<()> {
    use anyhow::Context;
    use erps_accounts::{backup::Restore, export::time};
    let [file, config] = args else {
        anyhow::bail!("expected: --check-backup|--restore-backup BACKUP CONFIG_PATH");
    };
    let config = erps::ErpsConfig::load(config)?;
    config.validate()?;
    let path = |path: &Option<String>, name| {
        let path = path.as_ref().with_context(|| format!("{name} is not set"));
        path.map(std::path::PathBuf::from)
    };
    let accounts = path(&config.accounts_path, "accounts_path")?;
    let state = path(&config.state_path, "state_path")?;
    let backup = Restore::read(
        file.as_ref(),
        &path(&config.backup_key_path, "backup_key_path")?,
        &path(&config.accounts_key_path, "accounts_key_path")?,
    )?;
    let deleted = || backup.deleted.iter().copied();
    let deleted: Vec<_> = deleted().map(erps::id::PlayerId::from_uuid).collect();
    let made = time(backup.made_ms);
    if write {
        anyhow::ensure!(
            !accounts.exists() && !state.exists(),
            "move the present files away first: {} and {}",
            accounts.display(),
            state.display()
        );
    }
    let to = write.then_some(state.as_path());
    let profiles = erps::store::FileStore::restore(&backup.play, deleted, to)?;
    let count = backup.accounts();
    if write {
        // Both or none, so that it can simply be tried again.
        backup.write(&accounts).inspect_err(|_| {
            let _ = std::fs::remove_file(&state);
        })?;
        println!("Restored {count} accounts and the ratings of {profiles} players from {made} UTC. Everybody has to log in again. What changed after that time is lost, new passwords included.");
    } else {
        println!("The backup from {made} UTC is good: {count} accounts and the ratings of {profiles} players. Nothing was written.");
    }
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
    match &config.blocked_names_path {
        Some(path) => {
            let list = erps_accounts::names::Blocklist::open(path.as_ref())?;
            if list.is_empty() {
                eprintln!(
                    "WARNING: {path} is missing or empty; players can call themselves anything"
                );
            }
            accounts.set_blocked_names(list);
        }
        None => eprintln!("WARNING: no blocked_names_path; players can call themselves anything"),
    }
    match (&config.backup_path, &config.backup_key_path) {
        (Some(folder), Some(key)) => accounts.set_backups(erps_accounts::backup::Backups::open(
            folder.as_ref(),
            key.as_ref(),
            config.backup_keep_days,
        )?),
        _ => eprintln!("WARNING: no backup_path; the accounts are not backed up"),
    }
    erps::grpc::serve_with_accounts(listen, config, Arc::new(accounts), servers, shutdown).await
}
