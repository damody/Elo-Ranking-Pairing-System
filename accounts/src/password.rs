//! Password rules and hashing.
use crate::{email::Email, keys::Key, Error};
use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Algorithm, Argon2, Params, Version,
};
use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use unicode_normalization::UnicodeNormalization;
use zeroize::Zeroizing;

pub const SHORTEST: usize = 10;
const LONGEST_BYTES: usize = 512;
/// The OWASP minimum for Argon2id; a public server refuses less.
pub const LEAST_MEMORY_KIB: u32 = 19 * 1024;
const AT_ONCE: usize = 4;
const WAITING: usize = 64;

/// Passwords of at least ten characters that every guessing tool tries first. Compared without
/// case and trailing digits or punctuation.
const COMMON: &[&str] = &[
    "password",
    "passw0rd",
    "p@ssword",
    "p@ssw0rd",
    "mypassword",
    "qwertyuiop",
    "qwerty",
    "qwertyuiopasdfghjkl",
    "asdfghjkl",
    "zxcvbnm",
    "1q2w3e4r5t",
    "1q2w3e4r5t6y",
    "1qaz2wsx3edc",
    "1qaz2wsx",
    "q1w2e3r4t5",
    "qazwsxedc",
    "iloveyou",
    "letmein",
    "welcome",
    "administrator",
    "admin",
    "football",
    "baseball",
    "superman",
    "princess",
    "sunshine",
    "abcdefghij",
    "abcdefghijk",
    "changeme",
    "trustno",
    "dragon",
    "monkey",
    "master",
    "starwars",
    "computer",
    "internet",
    "samsung",
    "minecraft",
    "pokemon",
    "leagueoflegends",
    "ji3g4go6",
    "ji32k7au4a83",
    "5201314",
    "woaini",
    "aa123456",
    "a123456789",
    "omoba",
    "omobaomoba",
];

fn normal(password: &str) -> Zeroizing<String> {
    // The same password typed on another system may use other code points.
    Zeroizing::new(password.nfkc().collect())
}
pub(crate) const LIKE_THE_ADDRESS: Error =
    Error::WeakPassword("the password must differ from the email address");
/// The rules that need no address.
pub fn check_alone(password: &str) -> Result<(), Error> {
    if password.len() > LONGEST_BYTES {
        return Err(Error::WeakPassword("the password is too long"));
    }
    let password = normal(password);
    let letters: Vec<char> = password.chars().collect();
    if letters.len() < SHORTEST {
        return Err(Error::WeakPassword(
            "the password needs at least 10 characters",
        ));
    }
    let lower = Zeroizing::new(password.to_lowercase());
    let core = lower.trim_end_matches(|c: char| c.is_ascii_digit() || c.is_ascii_punctuation());
    let steps: BTreeSet<i64> = letters
        .windows(2)
        .map(|pair| i64::from(u32::from(pair[1])) - i64::from(u32::from(pair[0])))
        .collect();
    let few = letters.iter().collect::<BTreeSet<_>>().len() < 4;
    let counting = steps.len() == 1 || matches!(lower.as_str(), "1234567890" | "0987654321");
    if few || counting || COMMON.contains(&lower.as_str()) || COMMON.contains(&core) {
        return Err(Error::WeakPassword("the password is too easy to guess"));
    }
    Ok(())
}
pub fn check(password: &str, email: &Email) -> Result<(), Error> {
    check_alone(password)?;
    let lower = Zeroizing::new(normal(password).to_lowercase());
    let core = lower.trim_end_matches(|c: char| c.is_ascii_digit() || c.is_ascii_punctuation());
    if lower.contains(email.as_str()) || core == email.name() || lower.as_str() == email.name() {
        return Err(LIKE_THE_ADDRESS);
    }
    Ok(())
}

/// Leave to do one slow job.
pub struct Place(OwnedSemaphorePermit);

/// How expensive one hash is. Stored with each hash, so it can be changed at any time: an
/// account gets the new cost at its next login.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cost {
    pub memory_kib: u32,
    pub passes: u32,
}
impl Default for Cost {
    fn default() -> Self {
        Self {
            memory_kib: 64 * 1024,
            passes: 3,
        }
    }
}

pub struct Hasher {
    inner: Arc<Inner>,
    running: Arc<Semaphore>,
    /// Running and waiting ones together.
    admitted: Arc<Semaphore>,
}
struct Inner {
    /// The first one is for new hashes.
    keys: Vec<Key>,
    params: Params,
    /// Checked when there is no account, so that both cases take equally long.
    nobody: String,
}
impl Inner {
    fn argon<'a>(&self, key: &'a Key) -> Result<Argon2<'a>, Error> {
        Argon2::new_with_secret(
            &*key.secret,
            Algorithm::Argon2id,
            Version::V0x13,
            self.params.clone(),
        )
        .map_err(|_| Error::Storage)
    }
    fn hash(&self, password: &str) -> Result<String, Error> {
        let mut salt = [0; 16];
        crate::keys::random(&mut salt).map_err(|_| Error::Storage)?;
        let salt = SaltString::encode_b64(&salt).map_err(|_| Error::Storage)?;
        let key = &self.keys[0];
        let hash = self.argon(key)?.hash_password(password.as_bytes(), &salt);
        let hash = hash.map_err(|_| Error::Storage)?;
        Ok(format!("{}{hash}", key.id))
    }
    fn verify(&self, password: &str, hash: &str) -> Result<bool, Error> {
        let (id, hash) = hash.split_at(hash.find('$').ok_or(Error::Storage)?);
        let Some(key) = self.keys.iter().find(|key| key.id == id) else {
            // Its key was removed: only a reset by mail helps. Take the usual time.
            let _ = self.hash(password);
            return Ok(false);
        };
        let hash = PasswordHash::new(hash).map_err(|_| Error::Storage)?;
        let argon = self.argon(key)?;
        Ok(argon.verify_password(password.as_bytes(), &hash).is_ok())
    }
}
impl Hasher {
    pub fn new(keys: Vec<Key>, cost: Cost) -> anyhow::Result<Self> {
        let params = Params::new(cost.memory_kib, cost.passes, 1, None)
            .map_err(|error| anyhow::anyhow!("Argon2 parameters: {error}"))?;
        let mut inner = Inner {
            keys,
            params,
            nobody: String::new(),
        };
        inner.nobody = inner.hash(&crate::keys::token()?)?;
        Ok(Self {
            inner: Arc::new(inner),
            running: Arc::new(Semaphore::new(AT_ONCE)),
            admitted: Arc::new(Semaphore::new(AT_ONCE + WAITING)),
        })
    }
    /// How long one hash takes on this machine: the best of three, as others may be busy.
    pub fn measure(&self) -> Result<Duration, Error> {
        let mut best = Duration::MAX;
        for _ in 0..3 {
            let start = Instant::now();
            self.inner.hash("how long does this take?")?;
            best = best.min(start.elapsed());
        }
        Ok(best)
    }
    /// More than a few waiting means an attack or an overload; refusing then is better than
    /// piling up memory. Ask before anything that cannot be taken back.
    pub fn place(&self) -> Result<Place, Error> {
        let place = self.admitted.clone().try_acquire_owned();
        place.map(Place).map_err(|_| Error::Busy)
    }
    /// Runs one slow job off the network threads.
    async fn run<T: Send + 'static>(
        &self,
        place: Place,
        job: impl FnOnce(&Inner) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let running = self.running.clone().acquire_owned().await;
        let running = running.map_err(|_| Error::Busy)?;
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            // Held until the work is done, also when the caller has gone away.
            let _held = (place, running);
            job(&inner)
        })
        .await
        .map_err(|_| Error::Storage)?
    }
    pub async fn hash(&self, place: Place, password: &str) -> Result<String, Error> {
        let password = normal(password);
        self.run(place, move |inner| inner.hash(&password)).await
    }
    /// Takes equally long without an account.
    pub async fn verify(
        &self,
        place: Place,
        password: &str,
        hash: Option<String>,
    ) -> Result<bool, Error> {
        let known = hash.is_some();
        // Hashing something long is no more work, but normalising it would be.
        let password = if password.len() <= LONGEST_BYTES {
            normal(password)
        } else {
            Zeroizing::default()
        };
        let right = self
            .run(place, move |inner| {
                inner.verify(&password, hash.as_deref().unwrap_or(&inner.nobody))
            })
            .await?;
        Ok(right && known)
    }
    /// Whether a stored hash was made with another key or other settings than today's.
    pub fn outdated(&self, hash: &str) -> bool {
        let Some(hash) = hash.strip_prefix(&self.inner.keys[0].id) else {
            return true;
        };
        let cost = |params: &Params| (params.m_cost(), params.t_cost(), params.p_cost());
        PasswordHash::new(hash)
            .ok()
            .and_then(|hash| Params::try_from(&hash).ok())
            .is_none_or(|params| cost(&params) != cost(&self.inner.params))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn hasher_with(key: u8) -> Hasher {
        let key = Key {
            id: format!("{key:08x}"),
            secret: Zeroizing::new([key; 32]),
        };
        let cost = Cost {
            memory_kib: LEAST_MEMORY_KIB,
            passes: 2,
        };
        Hasher::new(vec![key], cost).unwrap()
    }
    #[test]
    fn weak_passwords_are_refused_and_long_plain_ones_are_fine() {
        let email = Email::parse("someplayer@example.com").unwrap();
        for weak in [
            "short",
            "123456789",
            "1234567890",
            "9876543210",
            "aaaaaaaaaaaa",
            "ababababab",
            "abcdefghijkl",
            "Password123!",
            "qwertyuiop",
            "someplayer",
            "someplayer2026",
            "someplayer@example.com",
            "leagueoflegends1",
            "密碼密碼密碼密碼密碼",
        ] {
            assert!(check(weak, &email).is_err(), "{weak}");
        }
        assert!(check(&"長".repeat(1000), &email).is_err());
        for good in [
            "correct horse battery",
            "my dog eats rice",
            "今天天氣很好想打遊戲",
            "x9!kdPq72#v",
        ] {
            assert_eq!(check(good, &email), Ok(()), "{good}");
        }
    }
    #[tokio::test]
    async fn hashes_need_the_key_and_differ_every_time() {
        let hasher = hasher_with(7);
        let (a, b) = (
            hasher
                .hash(hasher.place().unwrap(), "correct horse")
                .await
                .unwrap(),
            hasher
                .hash(hasher.place().unwrap(), "correct horse")
                .await
                .unwrap(),
        );
        assert_ne!(a, b);
        assert!(a.starts_with("00000007$argon2id$v=19$m=19456,t=2,p=1$"));
        assert!(!hasher.outdated(&a));
        assert!(hasher.outdated(&a.replace("t=2", "t=1")));
        assert!(hasher
            .verify(hasher.place().unwrap(), "correct horse", Some(a.clone()))
            .await
            .unwrap());
        // Full-width letters are the same password.
        assert!(hasher
            .verify(hasher.place().unwrap(), "ｃorrect horse", Some(a.clone()))
            .await
            .unwrap());
        assert!(!hasher
            .verify(hasher.place().unwrap(), "Correct horse", Some(a.clone()))
            .await
            .unwrap());
        assert!(!hasher
            .verify(hasher.place().unwrap(), "correct horse", None)
            .await
            .unwrap());
        let other = hasher_with(8);
        assert!(!other
            .verify(other.place().unwrap(), "correct horse", Some(a))
            .await
            .unwrap());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_avalanche_of_logins_is_refused_not_queued() {
        let hasher = Arc::new(hasher_with(7));
        let jobs: Vec<_> = (0..300)
            .map(|_| {
                let hasher = hasher.clone();
                tokio::spawn(async move { hasher.verify(hasher.place()?, "x", None).await })
            })
            .collect();
        let mut busy = 0;
        for job in jobs {
            busy += usize::from(job.await.unwrap() == Err(Error::Busy));
        }
        assert!(busy > 100, "{busy}");
        assert_eq!(
            hasher.verify(hasher.place().unwrap(), "x", None).await,
            Ok(false),
            "usable again"
        );
    }
}
