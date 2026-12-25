//! The server's secrets and everything derived from them or from the system's random numbers.
//!
//! The key file has one line per key, `email <64 hex digits>` or `password <64 hex digits>`.
//! The first of each kind is used for everything new. Older ones below it still open what was
//! made with them, and an account moves to the current keys at its next login.
use crate::email::Email;
use anyhow::Context;
use hmac::{Hmac, Mac};
use ring::aead::{self, Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305, NONCE_LEN};
use sha2::{Digest, Sha256};
use std::{fs, io::Write, path::Path};
use zeroize::Zeroizing;

pub type Secret = Zeroizing<[u8; 32]>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Email,
    Password,
}
impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Email => "email",
            Self::Password => "password",
        }
    }
}
#[derive(Clone)]
pub struct Key {
    /// Derived from the key and stored with whatever was made with it.
    pub id: String,
    pub secret: Secret,
}
impl Key {
    fn new(kind: Kind, text: &str) -> Self {
        let derive = |what: &str| {
            let label = format!("erps-accounts-{}-{what}-v1", kind.name());
            mac(text.as_bytes(), label.as_bytes())
        };
        Self {
            id: hex(&derive("id")[..4]),
            secret: derive("key"),
        }
    }
}
/// Never empty: the first one is the current one.
pub struct Keys {
    email: Vec<Key>,
    password: Vec<Key>,
}
impl Keys {
    /// Reads the key file. A missing one is only created together with a new accounts file:
    /// with different keys every stored account would be unusable.
    pub fn open(path: &Path, create: bool) -> anyhow::Result<Self> {
        if !path.exists() {
            anyhow::ensure!(
                create,
                "the accounts key file is missing; restore it from its backup"
            );
            let lines = [new_line(Kind::Email)?, new_line(Kind::Password)?];
            write(path, &Zeroizing::new(lines.concat()))?;
        }
        #[cfg(unix)]
        {
            let mode = std::os::unix::fs::PermissionsExt::mode(&fs::metadata(path)?.permissions());
            anyhow::ensure!(
                mode & 0o077 == 0,
                "the accounts key file is open to other users; run chmod 600 on it"
            );
        }
        Self::parse(&Zeroizing::new(
            fs::read_to_string(path).context("accounts key file")?,
        ))
    }
    fn parse(text: &str) -> anyhow::Result<Self> {
        let mut keys = Self {
            email: Vec::new(),
            password: Vec::new(),
        };
        for (index, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            // Never quote the line: it may be a key.
            let damaged = || anyhow::anyhow!("accounts key file: line {} is damaged", index + 1);
            let (kind, digits) = line.split_once(' ').ok_or_else(damaged)?;
            let digits = digits.trim();
            anyhow::ensure!(
                digits.len() == 64 && digits.bytes().all(|b| b.is_ascii_hexdigit()),
                damaged()
            );
            match kind {
                "email" => keys.email.push(Key::new(Kind::Email, digits)),
                "password" => keys.password.push(Key::new(Kind::Password, digits)),
                _ => return Err(damaged()),
            }
        }
        anyhow::ensure!(
            !keys.email.is_empty() && !keys.password.is_empty(),
            "the accounts key file needs an email key and a password key"
        );
        Ok(keys)
    }
    /// Puts a new key above the others. A server uses it from its next start on.
    pub fn renew(path: &Path, kind: Kind) -> anyhow::Result<()> {
        let text = Zeroizing::new(fs::read_to_string(path).context("accounts key file")?);
        Self::parse(&text)?;
        let mut new = Zeroizing::new(new_line(kind)?);
        new.push_str(&text);
        write(path, &new)
    }
    pub fn password(&self) -> Vec<Key> {
        self.password.clone()
    }
    /// What an account is found by. Without the key nobody can test which addresses are in a
    /// leaked file.
    pub fn email(&self, email: &Email) -> String {
        fingerprint_with(&self.email[0], email)
    }
    /// The same under every key, the current one first.
    pub fn emails(&self, email: &Email) -> Vec<String> {
        let one = |key| fingerprint_with(key, email);
        self.email.iter().map(one).collect()
    }
    /// Whether a stored address fingerprint was made with a key of this file.
    pub fn knows_email(&self, stored: &str) -> bool {
        let id = stored.split(':').next();
        self.email.iter().any(|key| Some(key.id.as_str()) == id)
    }
    /// The address itself, for letters to the player: encrypted with a key derived from the
    /// current address key, and only valid together with the account's fingerprint.
    pub fn seal(&self, email: &Email) -> anyhow::Result<String> {
        let key = &self.email[0];
        let mut nonce = [0; NONCE_LEN];
        random(&mut nonce)?;
        let mut text = Zeroizing::new(email.as_str().as_bytes().to_vec());
        // Room for the tag, or growing would leave a readable copy behind.
        text.reserve_exact(aead::MAX_TAG_LEN);
        sealing(key)
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(fingerprint_with(key, email).as_bytes()),
                &mut *text,
            )
            .map_err(|_| anyhow::anyhow!("an address could not be encrypted"))?;
        Ok(format!("{}:{}{}", key.id, hex(&nonce), hex(&text)))
    }
    /// The address of the account with this fingerprint. Nothing if either was changed.
    pub fn unseal(&self, sealed: &str, fingerprint: &str) -> Option<Email> {
        let (id, digits) = sealed.split_once(':')?;
        let key = self.email.iter().find(|key| key.id == id)?;
        let mut bytes = Zeroizing::new(unhex(digits)?);
        let (nonce, text) = bytes.split_at_mut_checked(NONCE_LEN)?;
        let text = sealing(key)
            .open_in_place(
                Nonce::try_assume_unique_for_key(nonce).ok()?,
                Aad::from(fingerprint.as_bytes()),
                text,
            )
            .ok()?;
        Some(Email::stored(std::str::from_utf8(text).ok()?.to_owned()))
    }
    pub fn knows_password(&self, stored: &str) -> bool {
        let id = stored.split('$').next();
        self.password.iter().any(|key| Some(key.id.as_str()) == id)
    }
    /// Whether an account still depends on older keys.
    pub fn outdated(&self, email: &str, password: &str) -> bool {
        email.split(':').next() != Some(&self.email[0].id)
            || password.split('$').next() != Some(&self.password[0].id)
    }
    /// For the names in the file of attempts, which would otherwise show network addresses.
    pub fn limits(&self) -> Secret {
        mac(&*self.password[0].secret, b"erps-accounts-limits-v1")
    }
    /// Compares two secrets without telling by the time taken how much of them agrees.
    pub fn same(&self, a: &[u8], b: &[u8]) -> bool {
        let key = &*self.password[0].secret;
        let known = mac(key, a);
        let mut other = keyed(key);
        other.update(b);
        other.verify_slice(&*known).is_ok()
    }
}
fn sealing(key: &Key) -> LessSafeKey {
    let secret = mac(&*key.secret, b"erps-accounts-address-v1");
    LessSafeKey::new(UnboundKey::new(&CHACHA20_POLY1305, &*secret).expect("the key has 32 bytes"))
}
fn fingerprint_with(key: &Key, email: &Email) -> String {
    let mac = mac(&*key.secret, email.as_str().as_bytes());
    format!("{}:{}", key.id, hex(&*mac))
}
fn new_line(kind: Kind) -> anyhow::Result<String> {
    Ok(format!("{} {}\n", kind.name(), token()?))
}
/// Replaces the key file as a whole, readable for its owner only. On Windows the rights come
/// from the folder.
pub(crate) fn write(path: &Path, text: &str) -> anyhow::Result<()> {
    if let Some(folder) = path.parent().filter(|f| !f.as_os_str().is_empty()) {
        fs::create_dir_all(folder)?;
    }
    let temporary = path.with_extension("key-new");
    let _ = fs::remove_file(&temporary);
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&temporary).context("accounts key file")?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path).context("accounts key file")
}
fn keyed(key: &[u8]) -> Hmac<Sha256> {
    Hmac::new_from_slice(key).expect("HMAC takes keys of any length")
}
pub fn mac(key: &[u8], message: &[u8]) -> Secret {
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
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let digit = |value: u8| char::from(DIGITS[usize::from(value)]);
    bytes
        .iter()
        .flat_map(|byte| [digit(byte >> 4), digit(byte & 15)])
        .collect()
}
fn unhex(text: &str) -> Option<Vec<u8>> {
    let digit = |byte: u8| char::from(byte).to_digit(16).map(|digit| digit as u8);
    text.as_bytes()
        .chunks(2)
        .map(|pair| match pair {
            [high, low] => Some(digit(*high)? << 4 | digit(*low)?),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    fn keys(email: &[char]) -> Keys {
        let digits = |c: &char| c.to_string().repeat(64);
        let mut text: String = email.iter().map(|c| format!("email {}\n", digits(c))).collect();
        text.push_str(&format!("password {}\n", digits(&'f')));
        Keys::parse(&text).unwrap()
    }
    #[test]
    fn an_address_opens_with_its_own_key_and_account_only() {
        let [a, b] = ["a@example.com", "b@example.com"].map(|text| Email::parse(text).unwrap());
        let old = keys(&['1']);
        let sealed = old.seal(&a).unwrap();
        assert_ne!(sealed, old.seal(&a).unwrap(), "equal addresses must not look equal");
        let open = |keys: &Keys, account: &str| {
            keys.unseal(&sealed, account).map(|email| email.as_str().to_owned())
        };
        assert_eq!(open(&old, &old.email(&a)).unwrap(), a.as_str());
        assert_eq!(open(&keys(&['2', '1']), &old.email(&a)).unwrap(), a.as_str());
        assert!(open(&old, &old.email(&b)).is_none(), "moved to another account");
        assert!(open(&keys(&['2']), &old.email(&a)).is_none(), "another key");
    }
    proptest! {
        #[test]
        fn a_changed_address_is_never_opened(at in 0usize..200, to in "[0-9a-g:é]") {
            let keys = keys(&['1']);
            let email = Email::parse("player@example.com").unwrap();
            let sealed = keys.seal(&email).unwrap();
            let at = at % sealed.len();
            let changed = format!("{}{to}{}", &sealed[..at], &sealed[at + 1..]);
            prop_assume!(changed != sealed);
            prop_assert!(keys.unseal(&changed, &keys.email(&email)).is_none());
            prop_assert!(keys.unseal(&sealed[..at], &keys.email(&email)).is_none());
        }
        #[test]
        fn a_damaged_key_file_is_refused_without_quoting_it(text in "(email|password|x)? ?[0-9a-fg]{0,70}\n?.{0,20}") {
            if let Err(error) = Keys::parse(&text) {
                let shown = format!("{error:?}");
                prop_assert!(text.split_whitespace().all(|part| part.len() < 9 || !shown.contains(part)));
            }
        }
    }
    #[cfg(unix)]
    #[test]
    fn a_key_file_others_can_read_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("k");
        Keys::open(&path, true).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Keys::open(&path, false).is_err());
    }
}
