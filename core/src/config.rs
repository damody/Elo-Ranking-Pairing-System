use crate::matching::bot_fill::BotFillPolicy;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs, path::Path};
use thiserror::Error;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct ErpsConfig {
    pub deterministic_seed: u64,
    pub command_queue_capacity: usize,
    pub event_queue_capacity: usize,
    pub control_queue_capacity: usize,
    pub batch_window_ms: u64,
    pub initial_elo_delta: i32,
    pub elo_step: i32,
    pub elo_step_seconds: u64,
    pub maximum_elo_delta: i32,
    pub max_party_rating_spread: i32,
    pub party_size_rating_adjustment: i32,
    pub party_spread_rating_adjustment: i32,
    pub elo_established_k: f64,
    pub elo_provisional_k: f64,
    pub elo_provisional_matches: u32,
    pub elo_maximum_match_delta: i32,
    pub ready_timeout_seconds: u64,
    /// How long the first server asked may take to open a match.
    pub placement_timeout_seconds: u64,
    /// How long an accepted match looks for a server, over all tries. A server that is asked
    /// late still gets the time above.
    pub placement_total_seconds: u64,
    pub disconnect_grace_seconds: u64,
    /// Every connection is asked this often whether it is still there, and closed after twice
    /// as long without an answer. Only then does the disconnect grace begin.
    pub keepalive_seconds: u64,
    pub reject_credit_penalty: u8,
    pub timeout_credit_penalty: u8,
    pub minimum_credit: u8,
    pub credit_suspension_base_seconds: u64,
    pub heartbeat_interval_seconds: u64,
    pub unhealthy_after_missed: u32,
    pub lost_after_seconds: u64,
    pub allow_development_plaintext: bool,
    /// A test server for the local network, see `erps-server --lan-test`: encrypted, but mails
    /// may be written to a file. Refuses to listen on or to answer any other address.
    pub lan_test: bool,
    pub drain_mode: bool,
    pub graceful_shutdown_seconds: u64,
    pub tls_certificate_path: Option<String>,
    pub tls_private_key_path: Option<String>,
    pub server_classes: BTreeMap<String, ServerClassPolicy>,
    /// Journal of ratings, credit and running matches. Without it a restart forgets them.
    pub state_path: Option<String>,
    /// Whether matches that ran when the server stopped go on when it is back. Without it they
    /// are over without a result, for a computer where everything is closed together.
    pub resume_matches: bool,
    /// How player tokens are checked when no token map is configured.
    pub player_auth: PlayerAuth,
    /// Where `player_auth = "account"` keeps the accounts, and the key without which that file
    /// is worthless. Back them up in different places.
    pub accounts_path: Option<String>,
    pub accounts_key_path: Option<String>,
    /// Folder for the encrypted backup of accounts and ratings made once a day, and the file
    /// with its key, which must not be in that folder. Each backup is deleted after so many days.
    pub backup_path: Option<String>,
    pub backup_key_path: Option<String>,
    pub backup_keep_days: u32,
    /// Development only: mails are written to this file instead of being sent.
    pub mail_outbox_path: Option<String>,
    /// Mails sent per day at most, over all players.
    pub mails_per_day: u32,
    /// Words nobody may have in their name; the file explains itself in
    /// `config/blocked-names.example.txt` and can be changed while the server runs.
    pub blocked_names_path: Option<String>,
    /// Cost of one password check: memory and passes over it. The server measures at the start
    /// how long that takes and warns outside of 100 to 300 ms.
    pub password_memory_kib: u32,
    pub password_passes: u32,
    /// Addresses or ranges of proxies in front of this server. Only they are believed when
    /// `proxy_header` names another address. Empty: nobody is.
    pub trusted_proxies: Vec<String>,
    pub proxy_header: String,
    /// 5v5 parties waiting this long may meet uneven teams without a rating bonus; 0 = never.
    /// `erps-sim premades` shows no shorter waits from it, so it is off.
    pub five_v_five_relax_seconds: u64,
    /// What one player's 5v5 rating is compared with: themselves or their team's average.
    pub five_v_five_rating_basis: crate::rating::RatingBasis,
    pub leave_credit_penalty: u8,
    /// Share of a normal loss that teammates of a leaver take.
    pub leaver_team_loss_scale: f64,
    /// A match whose server stays lost this long ends without a result.
    pub lost_match_seconds: u64,
    /// A match without a result ends without one after this long.
    pub maximum_match_seconds: u64,
    /// Players without a connection or request for this long leave their party.
    pub session_idle_seconds: u64,
    /// How many players one player can keep off their own team.
    pub maximum_blocked_players: usize,
    pub bot_fill: BotFillPolicy,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlayerAuth {
    /// Any text is a player. Loopback development only.
    #[default]
    Development,
    /// The game client keeps a long random secret; the player ID is derived from it. For
    /// development: nobody can take such an account to another computer.
    Device,
    /// Email address and password; needs the `accounts` build feature.
    Account,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ServerClassPolicy {
    pub capacity_limit: u32,
    pub max_instances: u16,
    pub mode_costs: BTreeMap<String, u32>,
}

impl Default for ErpsConfig {
    fn default() -> Self {
        Self {
            deterministic_seed: 0x4552_5053,
            command_queue_capacity: 65_536,
            event_queue_capacity: 64,
            control_queue_capacity: 1_024,
            batch_window_ms: 0,
            initial_elo_delta: 100,
            elo_step: 50,
            elo_step_seconds: 5,
            maximum_elo_delta: 600,
            max_party_rating_spread: 600,
            party_size_rating_adjustment: 10,
            party_spread_rating_adjustment: 1,
            elo_established_k: 20.0,
            elo_provisional_k: 40.0,
            elo_provisional_matches: 10,
            elo_maximum_match_delta: 40,
            ready_timeout_seconds: 15,
            // Usually it takes one or two seconds. On a fully loaded machine 28 were seen, which
            // the second try leaves room for.
            placement_timeout_seconds: 20,
            placement_total_seconds: 60,
            disconnect_grace_seconds: 30,
            keepalive_seconds: 10,
            reject_credit_penalty: 2,
            timeout_credit_penalty: 5,
            minimum_credit: 60,
            credit_suspension_base_seconds: 60,
            heartbeat_interval_seconds: 2,
            unhealthy_after_missed: 3,
            lost_after_seconds: 10,
            allow_development_plaintext: false,
            lan_test: false,
            drain_mode: false,
            graceful_shutdown_seconds: 10,
            tls_certificate_path: None,
            tls_private_key_path: None,
            server_classes: BTreeMap::new(),
            state_path: None,
            player_auth: PlayerAuth::Development,
            accounts_path: None,
            accounts_key_path: None,
            backup_path: None,
            backup_key_path: None,
            backup_keep_days: 30,
            mail_outbox_path: None,
            mails_per_day: 500,
            blocked_names_path: None,
            password_memory_kib: 64 * 1024,
            password_passes: 3,
            trusted_proxies: Vec::new(),
            proxy_header: "x-forwarded-for".into(),
            five_v_five_relax_seconds: 0,
            five_v_five_rating_basis: Default::default(),
            leave_credit_penalty: 10,
            resume_matches: true,
            leaver_team_loss_scale: 0.5,
            lost_match_seconds: 120,
            maximum_match_seconds: 3 * 3600,
            session_idle_seconds: 900,
            maximum_blocked_players: 3,
            bot_fill: BotFillPolicy::default(),
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("failed to read ERPS config: {0}")]
    Read(String),
    #[error("failed to parse ERPS config: {0}")]
    Parse(String),
    #[error("{0} must be greater than zero")]
    Zero(&'static str),
    #[error("maximum_elo_delta must be >= initial_elo_delta")]
    EloRange,
    #[error("credit values must be in 0..=100")]
    CreditRange,
    #[error("server class {class} max_instances must be in 1..=100")]
    InstanceLimit { class: String },
    #[error("server class {class} must have positive capacity and mode costs")]
    ServerCapacity { class: String },
    #[error("{0} must be in 0..=1")]
    Share(&'static str),
    #[error(
        "bot_fill: join_after_seconds must not exceed the other waits and rating_percent must be at most 100"
    )]
    BotFill,
    #[error(
        "player_auth = \"device\" and mail_outbox_path are for development on one machine only"
    )]
    DevelopmentOnly,
    #[error("backups need player_auth = \"account\", backup_path, backup_key_path and 1 to 365 for backup_keep_days")]
    Backups,
    #[error("player_auth = \"account\" needs accounts_path and accounts_key_path")]
    AccountFiles,
    #[error("a public server needs at least password_memory_kib = 19456 and password_passes = 2")]
    PasswordCost,
    #[error("trusted_proxies holds something that is no address or range, or proxy_header is no header name")]
    Proxies,
    #[error("lan_test needs encryption and no proxies")]
    LanTest,
    #[error("TLS certificate and private key must be configured together")]
    TlsPair,
}

impl ErpsConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let text = fs::read_to_string(path).map_err(|e| ConfigError::Read(e.to_string()))?;
        let config: Self = toml::from_str(&text).map_err(|e| ConfigError::Parse(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn proxies(&self) -> Result<crate::origin::TrustedProxies, ConfigError> {
        crate::origin::TrustedProxies::new(&self.trusted_proxies, &self.proxy_header)
            .ok_or(ConfigError::Proxies)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        for (name, value) in [
            ("command_queue_capacity", self.command_queue_capacity),
            ("event_queue_capacity", self.event_queue_capacity),
            ("control_queue_capacity", self.control_queue_capacity),
        ] {
            if value == 0 {
                return Err(ConfigError::Zero(name));
            }
        }
        for (name, value) in [
            ("lost_match_seconds", self.lost_match_seconds),
            ("maximum_match_seconds", self.maximum_match_seconds),
            ("session_idle_seconds", self.session_idle_seconds),
            ("elo_step_seconds", self.elo_step_seconds),
            ("ready_timeout_seconds", self.ready_timeout_seconds),
            ("placement_timeout_seconds", self.placement_timeout_seconds),
            ("placement_total_seconds", self.placement_total_seconds),
            ("disconnect_grace_seconds", self.disconnect_grace_seconds),
            ("keepalive_seconds", self.keepalive_seconds),
            (
                "credit_suspension_base_seconds",
                self.credit_suspension_base_seconds,
            ),
            (
                "heartbeat_interval_seconds",
                self.heartbeat_interval_seconds,
            ),
            ("lost_after_seconds", self.lost_after_seconds),
            ("graceful_shutdown_seconds", self.graceful_shutdown_seconds),
        ] {
            if value == 0 {
                return Err(ConfigError::Zero(name));
            }
        }
        if self.initial_elo_delta < 0
            || self.elo_step < 0
            || self.maximum_elo_delta < self.initial_elo_delta
            || self.max_party_rating_spread < 0
        {
            return Err(ConfigError::EloRange);
        }
        if !self.elo_established_k.is_finite()
            || !self.elo_provisional_k.is_finite()
            || self.elo_established_k <= 0.0
            || self.elo_provisional_k <= 0.0
            || self.elo_maximum_match_delta <= 0
        {
            return Err(ConfigError::EloRange);
        }
        if self.minimum_credit > 100
            || self.reject_credit_penalty > 100
            || self.timeout_credit_penalty > 100
            || self.leave_credit_penalty > 100
        {
            return Err(ConfigError::CreditRange);
        }
        if !(0.0..=1.0).contains(&self.leaver_team_loss_scale) {
            return Err(ConfigError::Share("leaver_team_loss_scale"));
        }
        if self.bot_fill.enabled
            && (self.bot_fill.rating_percent > 100
                || self.bot_fill.join_after_seconds > self.bot_fill.after_seconds
                || self.bot_fill.join_after_seconds > self.bot_fill.few_online_after_seconds)
        {
            return Err(ConfigError::BotFill);
        }
        let development = self.allow_development_plaintext && self.tls_certificate_path.is_none();
        if !development
            && (self.player_auth == PlayerAuth::Device
                || self.mail_outbox_path.is_some() && !self.lan_test)
        {
            return Err(ConfigError::DevelopmentOnly);
        }
        if self.player_auth == PlayerAuth::Account
            && (self.accounts_path.is_none() || self.accounts_key_path.is_none())
        {
            return Err(ConfigError::AccountFiles);
        }
        if self.backup_path.is_some() || self.backup_key_path.is_some() {
            let complete = self.backup_path.is_some() && self.backup_key_path.is_some();
            let accounts = self.player_auth == PlayerAuth::Account;
            if !complete || !accounts || !(1..=365).contains(&self.backup_keep_days) {
                return Err(ConfigError::Backups);
            }
        }
        if !development && (self.password_memory_kib < 19_456 || self.password_passes < 2) {
            return Err(ConfigError::PasswordCost);
        }
        self.proxies()?;
        // Behind a proxy everybody seems to be near.
        if self.lan_test
            && (self.tls_certificate_path.is_none() || !self.trusted_proxies.is_empty())
        {
            return Err(ConfigError::LanTest);
        }
        if self.tls_certificate_path.is_some() != self.tls_private_key_path.is_some() {
            return Err(ConfigError::TlsPair);
        }
        for (class, policy) in &self.server_classes {
            if !(1..=100).contains(&policy.max_instances) {
                return Err(ConfigError::InstanceLimit {
                    class: class.clone(),
                });
            }
            if policy.capacity_limit == 0 || policy.mode_costs.values().any(|cost| *cost == 0) {
                return Err(ConfigError::ServerCapacity {
                    class: class.clone(),
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    #[test]
    fn defaults_are_valid() {
        ErpsConfig::default().validate().unwrap();
    }
    #[test]
    fn shipped_development_config_loads_and_defines_all_mode_costs() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../config/development.toml");
        let config = ErpsConfig::load(path).unwrap();
        assert!(config.allow_development_plaintext);
        let standard = &config.server_classes["standard"];
        assert_eq!(standard.max_instances, 20);
        assert_eq!(standard.mode_costs.len(), 3);
        assert!(standard.mode_costs.values().all(|cost| *cost > 0));
    }
    #[test]
    fn development_shortcuts_are_refused_on_a_public_server() {
        let public = ErpsConfig {
            tls_certificate_path: Some("c".into()),
            tls_private_key_path: Some("k".into()),
            ..Default::default()
        };
        public.validate().unwrap();
        let device = ErpsConfig {
            player_auth: PlayerAuth::Device,
            ..public.clone()
        };
        assert_eq!(device.validate(), Err(ConfigError::DevelopmentOnly));
        let also_plaintext = ErpsConfig {
            allow_development_plaintext: true,
            ..device.clone()
        };
        assert_eq!(also_plaintext.validate(), Err(ConfigError::DevelopmentOnly));
        let outbox = ErpsConfig {
            mail_outbox_path: Some("m".into()),
            ..public.clone()
        };
        assert_eq!(outbox.validate(), Err(ConfigError::DevelopmentOnly));
        let public_again = public.clone();
        let no_files = ErpsConfig {
            player_auth: PlayerAuth::Account,
            ..public
        };
        assert_eq!(no_files.validate(), Err(ConfigError::AccountFiles));
        let cheap = ErpsConfig {
            password_memory_kib: 8,
            ..public_again.clone()
        };
        assert_eq!(cheap.validate(), Err(ConfigError::PasswordCost));
        let everybody = ErpsConfig {
            trusted_proxies: vec!["0.0.0.0/0".into()],
            ..public_again
        };
        assert_eq!(everybody.validate(), Err(ConfigError::Proxies));
        let own_machine = ErpsConfig {
            player_auth: PlayerAuth::Device,
            allow_development_plaintext: true,
            ..Default::default()
        };
        own_machine.validate().unwrap();
    }
    #[test]
    fn shipped_production_example_is_tls_only_and_has_trusted_server_classes() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../config/production.example.toml");
        let config = ErpsConfig::load(path).unwrap();
        assert!(!config.allow_development_plaintext);
        assert_eq!(config.player_auth, PlayerAuth::Account);
        assert!(config.tls_certificate_path.is_some());
        assert!(config.tls_private_key_path.is_some());
        // The match agent reports exactly this, and other costs would be refused.
        let agent = &config.server_classes["match_agent"];
        assert_eq!(agent.mode_costs, BTreeMap::from([("5v5".to_owned(), 1)]));
        for policy in config.server_classes.values() {
            assert!((1..=100).contains(&policy.max_instances));
            assert!(policy.mode_costs.contains_key("5v5"));
            assert!(policy.mode_costs.values().all(|cost| *cost > 0));
        }
    }
    #[test]
    fn zero_queue_is_rejected() {
        let mut c = ErpsConfig::default();
        c.command_queue_capacity = 0;
        assert_eq!(
            c.validate(),
            Err(ConfigError::Zero("command_queue_capacity"))
        );
    }
    #[test]
    fn invalid_instance_limit_is_rejected() {
        let mut c = ErpsConfig::default();
        c.server_classes.insert(
            "x".into(),
            ServerClassPolicy {
                capacity_limit: 10,
                max_instances: 101,
                mode_costs: BTreeMap::from([("1v1".into(), 1)]),
            },
        );
        assert!(matches!(
            c.validate(),
            Err(ConfigError::InstanceLimit { .. })
        ));
    }
    #[test]
    fn zero_mode_cost_is_rejected() {
        let mut c = ErpsConfig::default();
        c.server_classes.insert(
            "x".into(),
            ServerClassPolicy {
                capacity_limit: 10,
                max_instances: 1,
                mode_costs: BTreeMap::from([("1v1".into(), 0)]),
            },
        );
        assert!(matches!(
            c.validate(),
            Err(ConfigError::ServerCapacity { .. })
        ));
    }
    #[test]
    fn only_a_test_server_for_the_local_network_writes_mails_to_a_file_when_encrypted() {
        let mut c = ErpsConfig {
            tls_certificate_path: Some("c".into()),
            tls_private_key_path: Some("k".into()),
            mail_outbox_path: Some("mail".into()),
            ..Default::default()
        };
        assert_eq!(c.validate(), Err(ConfigError::DevelopmentOnly));
        c.lan_test = true;
        assert_eq!(c.validate(), Ok(()));
        c.player_auth = PlayerAuth::Device;
        assert_eq!(c.validate(), Err(ConfigError::DevelopmentOnly));
        c.player_auth = PlayerAuth::Development;
        c.trusted_proxies = vec!["10.0.0.5".into()];
        assert_eq!(c.validate(), Err(ConfigError::LanTest));
        let plain = ErpsConfig {
            lan_test: true,
            allow_development_plaintext: true,
            ..Default::default()
        };
        assert_eq!(plain.validate(), Err(ConfigError::LanTest));
    }
    #[test]
    fn tls_pair_is_atomic() {
        let mut c = ErpsConfig::default();
        c.tls_certificate_path = Some("server.pem".into());
        assert_eq!(c.validate(), Err(ConfigError::TlsPair));
    }
    #[test]
    fn negative_matching_ranges_are_rejected() {
        for mutate in [
            |c: &mut ErpsConfig| c.initial_elo_delta = -1,
            |c: &mut ErpsConfig| c.elo_step = -1,
            |c: &mut ErpsConfig| c.max_party_rating_spread = -1,
        ] {
            let mut config = ErpsConfig::default();
            mutate(&mut config);
            assert_eq!(config.validate(), Err(ConfigError::EloRange));
        }
    }
}
