//! A matchmaking server for the local network, to try the game on phones and other computers.
//!
//! Always encrypted, with a certificate made here. Clients get `root.pem` and trust it instead
//! of the system's list. Mails are written to a file, so such a server must not be reachable
//! from outside: it only listens on a private address and only answers private ones.
use crate::{
    config::{PlayerAuth, ServerClassPolicy},
    grpc::ServerTokenValidator,
    id::ServerId,
    matching::bot_fill::BotFillPolicy,
    origin::is_near,
    ErpsConfig,
};
use anyhow::Context;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, CidrSubnet, DnType, GeneralSubtree, IsCa,
    KeyPair, KeyUsagePurpose, NameConstraints, SanType,
};
use std::{
    fs,
    io::Write,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket},
    path::{Path, PathBuf},
};
use tonic::Status;

/// The ranges the root certificate is good for: with its key nobody can pose as a server
/// outside of a local network.
const NEAR: [([u8; 4], u8); 4] = [
    ([127, 0, 0, 0], 8),
    ([10, 0, 0, 0], 8),
    ([172, 16, 0, 0], 12),
    ([192, 168, 0, 0], 16),
];
/// What the match hosts have to call themselves.
pub const HOST_CLASS: &str = "match_agent";
/// How the Android emulator calls the computer it runs on.
const EMULATOR_HOST: Ipv4Addr = Ipv4Addr::new(10, 0, 2, 2);

/// `lan`, or an address of this computer, each with an optional `:port`.
pub fn address(text: &str) -> anyhow::Result<SocketAddrV4> {
    let (host, port) = text.split_once(':').unwrap_or((text, "50051"));
    let port = port.parse().context("the port is not a number")?;
    let host = match host {
        "lan" => leaving_for(Ipv4Addr::new(192, 0, 2, 1))
            .filter(Ipv4Addr::is_private)
            .context("no local network found; give the address of this computer")?,
        host => host.parse().context("expected lan or an IPv4 address")?,
    };
    anyhow::ensure!(
        is_near(host.into()),
        "{host} is no address of a local network"
    );
    Ok(SocketAddrV4::new(host, port))
}
/// The own address the system would use towards `target`. Nothing is sent.
fn leaving_for(target: Ipv4Addr) -> Option<Ipv4Addr> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect((target, 9)).ok()?;
    match socket.local_addr().ok()? {
        SocketAddr::V4(address) => Some(*address.ip()),
        SocketAddr::V6(_) => None,
    }
}

/// Everything such a server needs. The folder can be used again: players keep their accounts
/// and clients their `root.pem`, also when the address of the computer changes.
pub struct Setup {
    pub config: ErpsConfig,
    pub hosts: OneSecret,
    /// For the clients. Holds no secret.
    pub root: PathBuf,
    /// The secret of the machines that run matches.
    pub host_secret: PathBuf,
    pub mails: PathBuf,
}
pub fn setup(folder: &Path, address: Ipv4Addr) -> anyhow::Result<Setup> {
    let private = folder.join("private");
    create_private(&private)?;
    let root = folder.join("root.pem");
    let root_key = private.join("root.key");
    let key = if root_key.exists() && root.exists() {
        KeyPair::from_pem(&fs::read_to_string(&root_key)?).context("root.key is damaged")?
    } else {
        let key = KeyPair::generate()?;
        write_private(&root_key, &key.serialize_pem())?;
        fs::write(&root, root_certificate(&key)?.pem())?;
        key
    };
    let server_key = KeyPair::generate()?;
    let certificate = private.join("server.pem");
    let certificate_key = private.join("server.key");
    fs::write(
        &certificate,
        server_certificate(address, &server_key, &key)?.pem(),
    )?;
    write_private(&certificate_key, &server_key.serialize_pem())?;
    let host_secret = private.join("host.secret");
    if !host_secret.exists() {
        // 256 random bits.
        write_private(&host_secret, &erps_accounts::keys::token()?)?;
    }
    let secret = fs::read_to_string(&host_secret)?.trim().to_owned();
    anyhow::ensure!(secret.len() >= 32, "host.secret is damaged");
    let mails = private.join("mail.txt");
    // Put there by hand, if at all.
    let blocked_names = folder.join("blocked-names.txt");
    let text = |path: &Path| Some(path.display().to_string());
    Ok(Setup {
        config: ErpsConfig {
            lan_test: true,
            tls_certificate_path: text(&certificate),
            tls_private_key_path: text(&certificate_key),
            player_auth: PlayerAuth::Account,
            accounts_path: text(&private.join("accounts.jsonl")),
            accounts_key_path: text(&private.join("accounts.key")),
            mail_outbox_path: text(&mails),
            blocked_names_path: text(&blocked_names).filter(|_| blocked_names.exists()),
            backup_path: text(&folder.join("backups")),
            backup_key_path: text(&private.join("backup.key")),
            state_path: text(&private.join("state.jsonl")),
            server_classes: [(
                HOST_CLASS.to_owned(),
                ServerClassPolicy {
                    capacity_limit: 20,
                    max_instances: 20,
                    mode_costs: [("5v5".to_owned(), 1)].into(),
                },
            )]
            .into(),
            bot_fill: BotFillPolicy {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        },
        hosts: OneSecret(secret),
        root,
        host_secret,
        mails,
    })
}

impl Setup {
    /// For somebody trying the game alone, who closes everything whenever they like: that must
    /// neither leave a match behind nor cost them credit.
    pub fn practice(&mut self) {
        let config = &mut self.config;
        config.resume_matches = false;
        config.minimum_credit = 0;
        config.reject_credit_penalty = 0;
        config.timeout_credit_penalty = 0;
        config.leave_credit_penalty = 0;
    }
}

/// Lets every machine in that knows the secret, whatever ID it gives itself.
pub struct OneSecret(String);
impl ServerTokenValidator for OneSecret {
    fn validate(&self, token: &str, _: ServerId) -> Result<(), Status> {
        // Hashes, so that the time taken tells nothing about the secret.
        let digest = |text: &str| crate::sha256::digest(text.as_bytes());
        if digest(token) == digest(&self.0) {
            Ok(())
        } else {
            Err(Status::unauthenticated("invalid game server bearer token"))
        }
    }
}

fn year() -> i32 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    1970 + (now.unwrap_or_default().as_secs() / 31_556_952) as i32
}
/// The same for the same key, except for its dates.
fn root_certificate(key: &KeyPair) -> anyhow::Result<Certificate> {
    let mut params = CertificateParams::default();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, "ERPS local network test");
    params.not_before = rcgen::date_time_ymd(year() - 1, 1, 1);
    params.not_after = rcgen::date_time_ymd(year() + 10, 1, 1);
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let near = NEAR.map(|(network, bits)| {
        GeneralSubtree::IpAddress(CidrSubnet::from_v4_prefix(network, bits))
    });
    params.name_constraints = Some(NameConstraints {
        permitted_subtrees: near
            .into_iter()
            .chain([GeneralSubtree::DnsName("localhost".into())])
            .collect(),
        excluded_subtrees: Vec::new(),
    });
    Ok(params.self_signed(key)?)
}
fn server_certificate(
    address: Ipv4Addr,
    key: &KeyPair,
    root: &KeyPair,
) -> anyhow::Result<Certificate> {
    let mut params = CertificateParams::new(vec!["localhost".to_owned()])?;
    let mut addresses = vec![Ipv4Addr::LOCALHOST, EMULATOR_HOST, address];
    addresses.dedup();
    params
        .subject_alt_names
        .extend(addresses.into_iter().map(|a| SanType::IpAddress(a.into())));
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, "ERPS test server");
    params.not_before = rcgen::date_time_ymd(year() - 1, 1, 1);
    params.not_after = rcgen::date_time_ymd(year() + 2, 1, 1);
    params.use_authority_key_identifier_extension = true;
    Ok(params.signed_by(key, &root_certificate(root)?, root)?)
}
fn create_private(folder: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(folder)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(folder, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}
/// On Windows the rights come from the folder.
fn write_private(path: &Path, text: &str) -> anyhow::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)?.write_all(text.as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_addresses_of_a_local_network_are_taken() {
        assert_eq!(address("127.0.0.1:5").unwrap().port(), 5);
        assert_eq!(address("192.168.1.20").unwrap().port(), 50051);
        for text in [
            "0.0.0.0",
            "8.8.8.8",
            "100.64.1.2",
            "example.com",
            "10.0.0.1:x",
            "",
        ] {
            assert!(address(text).is_err(), "{text}");
        }
        for (text, near) in [
            ("::ffff:192.168.1.9", true),
            ("::1", true),
            ("203.0.113.9", false),
            ("2001:db8::1", false),
        ] {
            assert_eq!(is_near(text.parse().unwrap()), near, "{text}");
        }
    }
}
