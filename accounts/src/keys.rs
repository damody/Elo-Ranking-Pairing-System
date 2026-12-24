//! The server's secret and everything derived from it or from the system's random numbers.
use crate::email::Email;
use anyhow::Context;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::{fs, io::Write, path::Path};
use zeroize::Zeroizing;

type Secret = Zeroizing<[u8; 32]>;

pub struct Keys {
    email: Secret,
    password: Secret,
    check: String,
}
impl Keys {
    /// Reads the key file. A missing one is only created together with a new accounts file:
    /// with a different key every stored account would be unusable.
    pub fn open(path: &Path, create: bool) -> anyhow::Result<Self> {
        if !path.exists() {
            anyhow::ensure!(
                create,
                "the accounts key file is missing; restore it from its backup"
            );
            if let Some(folder) = path.parent().filter(|f| !f.as_os_str().is_empty()) {
                fs::create_dir_all(folder)?;
            }
            let mut key = Zeroizing::new([0; 32]);
            random(&mut *key)?;
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let mut file = options.open(path).context("accounts key file")?;
            file.write_all(Zeroizing::new(hex(&*key)).as_bytes())?;
            file.sync_all()?;
        }
        let text = Zeroizing::new(fs::read_to_string(path).context("accounts key file")?);
        let text = text.trim();
        anyhow::ensure!(
            text.len() == 64 && text.bytes().all(|b| b.is_ascii_hexdigit()),
            "the accounts key file must hold 64 hexadecimal digits"
        );
        Ok(Self::derive(text.as_bytes()))
    }
    fn derive(master: &[u8]) -> Self {
        Self {
            email: mac(master, b"erps-accounts-email-v1"),
            password: mac(master, b"erps-accounts-password-v1"),
            check: hex(&*mac(master, b"erps-accounts-check-v1")),
        }
    }
    /// Stored next to the accounts to notice a wrong key file at the start.
    pub fn check(&self) -> String {
        self.check.clone()
    }
    pub fn password(&self) -> Secret {
        self.password.clone()
    }
    /// Without the key nobody can test which addresses are in a leaked file.
    pub fn email(&self, email: &Email) -> String {
        hex(&*mac(&*self.email, email.as_str().as_bytes()))
    }
    /// Compares two secrets without telling by the time taken how much of them agrees.
    pub fn same(&self, a: &[u8], b: &[u8]) -> bool {
        let known = mac(&*self.password, a);
        let mut other = keyed(&*self.password);
        other.update(b);
        other.verify_slice(&*known).is_ok()
    }
}
fn keyed(key: &[u8]) -> Hmac<Sha256> {
    Hmac::new_from_slice(key).expect("HMAC takes keys of any length")
}
fn mac(key: &[u8], message: &[u8]) -> Secret {
    let mut mac = keyed(key);
    mac.update(message);
    Zeroizing::new(mac.finalize().into_bytes().into())
}
pub fn random(bytes: &mut [u8]) -> anyhow::Result<()> {
    getrandom::fill(bytes).map_err(|error| anyhow::anyhow!("no random numbers: {error}"))
}
/// A login token: 256 random bits.
pub fn token() -> anyhow::Result<String> {
    let mut bytes = Zeroizing::new([0; 32]);
    random(&mut *bytes)?;
    Ok(hex(&*bytes))
}
/// What is stored of a token. It is random, so a plain hash cannot be guessed back.
pub fn fingerprint(token: &str) -> String {
    hex(&Sha256::digest(token.as_bytes()))
}
/// A code of evenly distributed digits.
pub fn digits(count: usize) -> anyhow::Result<String> {
    let mut out = String::with_capacity(count);
    while out.len() < count {
        let mut byte = [0];
        random(&mut byte)?;
        // 250..=255 would make the low digits more likely.
        if byte[0] < 250 {
            out.push(char::from(b'0' + byte[0] % 10));
        }
    }
    Ok(out)
}
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let digit = |value: u8| char::from(DIGITS[usize::from(value)]);
    bytes
        .iter()
        .flat_map(|byte| [digit(byte >> 4), digit(byte & 15)])
        .collect()
}
