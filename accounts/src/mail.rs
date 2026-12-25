//! Sending mail. A real service implements [`Mailer`]; [`Outbox`] is for one's own machine.
use crate::email::Email;
use std::{
    fmt::Write,
    path::PathBuf,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Purpose {
    Register,
    ResetPassword,
    ChangeEmail,
}
/// What to write to a player. The mailer chooses the words.
pub enum Mail {
    RegisterCode(String),
    ResetCode(String),
    ChangeCode(String),
    /// To the old address, whose owner may know nothing of it.
    EmailChanged,
    /// Somebody tried to sign up with, or change to, an address that already has an account.
    AlreadyRegistered,
}
impl Mail {
    pub(crate) fn code(purpose: Purpose, code: String) -> Self {
        match purpose {
            Purpose::Register => Self::RegisterCode(code),
            Purpose::ResetPassword => Self::ResetCode(code),
            Purpose::ChangeEmail => Self::ChangeCode(code),
        }
    }
    /// Subject and text in the game's language.
    pub fn text(&self) -> (&'static str, String) {
        const IGNORE: &str = "如果不是你本人操作，請忽略這封信。";
        match self {
            Self::RegisterCode(code) => (
                "註冊驗證碼",
                format!("你的註冊驗證碼是 {code}，15 分鐘內有效。\n{IGNORE}\n"),
            ),
            Self::ResetCode(code) => (
                "重設密碼驗證碼",
                format!("你的重設密碼驗證碼是 {code}，15 分鐘內有效。請不要告訴任何人。\n{IGNORE}\n"),
            ),
            Self::ChangeCode(code) => (
                "更換信箱驗證碼",
                format!("你的更換信箱驗證碼是 {code}，15 分鐘內有效。輸入之後，帳號會改用這個信箱登入。\n{IGNORE}\n"),
            ),
            Self::EmailChanged => (
                "帳號的信箱已經更換",
                "你的帳號已改用另一個信箱登入，這個信箱不能再用來登入或找回密碼。如果不是你本人操作，請盡快與我們聯絡。\n".to_owned(),
            ),
            Self::AlreadyRegistered => (
                "這個信箱已經註冊過",
                format!("有人想用這個信箱註冊，或把帳號換成這個信箱，但它已經有帳號了。忘記密碼時，請在登入畫面選「忘記密碼」。\n{IGNORE}\n"),
            ),
        }
    }
}
/// Must return at once and send in the background. Failures may be logged, but never with the
/// address or the text.
pub trait Mailer: Send + Sync + 'static {
    fn send(&self, to: Email, mail: Mail);
    /// Drops copies kept of mails to an address whose account was deleted.
    fn forget(&self, _to: &Email) {}
    /// Called about once a minute, to drop copies that are of no more use.
    fn tidy(&self) {}
}
/// Writes mails to a file instead of sending them. Development and internal tests only: the
/// file holds addresses and codes. A mail stays as long as its code is good; codes do not
/// survive the server, and neither does the file.
pub struct Outbox {
    path: PathBuf,
    kept: Duration,
    mails: Mutex<Vec<Kept>>,
}
struct Kept {
    sent: Instant,
    to: Email,
    text: String,
}
impl Outbox {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::keeping(path, Duration::from_millis(crate::CODE_LIFETIME_MS))
    }
    pub(crate) fn keeping(path: impl Into<PathBuf>, kept: Duration) -> Self {
        let outbox = Self {
            path: path.into(),
            kept,
            mails: Mutex::default(),
        };
        outbox.remove();
        outbox
    }
    /// Changes the list and then the file, without what is too old.
    fn update(&self, change: impl FnOnce(&mut Vec<Kept>)) {
        let mut mails = self.mails.lock().unwrap_or_else(PoisonError::into_inner);
        change(&mut mails);
        mails.retain(|mail| mail.sent.elapsed() < self.kept);
        if mails.is_empty() {
            return self.remove();
        }
        let mut all = String::new();
        for mail in mails.iter() {
            let _ = write!(all, "To: {}\n{}\n", mail.to.as_str(), mail.text);
        }
        if let Err(error) = std::fs::write(&self.path, all) {
            tracing::error!(kind = ?error.kind(), "the mail outbox could not be written");
        }
    }
    fn remove(&self) {
        match std::fs::remove_file(&self.path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                tracing::error!(kind = ?error.kind(), "the mail outbox could not be cleared");
            }
            _ => {}
        }
    }
}
impl Mailer for Outbox {
    fn send(&self, to: Email, mail: Mail) {
        let (subject, text) = mail.text();
        let text = format!("Subject: {subject}\n\n{text}");
        self.update(|mails| {
            mails.push(Kept {
                sent: Instant::now(),
                to,
                text,
            })
        });
    }
    fn forget(&self, to: &Email) {
        self.update(|mails| mails.retain(|mail| mail.to.as_str() != to.as_str()));
    }
    fn tidy(&self) {
        let mails = self.mails.lock().unwrap_or_else(PoisonError::into_inner);
        let old = mails.iter().any(|mail| mail.sent.elapsed() >= self.kept);
        drop(mails);
        if old {
            self.update(|_| ());
        }
    }
}
impl Drop for Outbox {
    fn drop(&mut self) {
        self.remove();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_file_holds_nothing_longer_than_it_is_needed() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("mail.txt");
        std::fs::write(&path, "left behind by a crash").unwrap();
        let file = || std::fs::read_to_string(&path).unwrap_or_default();
        let [a, b] = ["a@example.com", "b@example.com"].map(|text| Email::parse(text).unwrap());
        let kept = Duration::from_millis(400);
        let outbox = Outbox::keeping(&path, kept);
        assert!(!path.exists());
        outbox.send(a.clone(), Mail::RegisterCode("11111111".into()));
        outbox.send(b.clone(), Mail::ResetCode("22222222".into()));
        outbox.send(a.clone(), Mail::EmailChanged);
        assert!(file().contains("To: a@example.com\nSubject: ") && file().contains("22222222"));
        outbox.forget(&a);
        assert!(!file().contains("a@example.com") && !file().contains("11111111"));
        assert!(file().contains("22222222"));
        std::thread::sleep(kept);
        outbox.tidy();
        assert!(!path.exists());
        outbox.send(b, Mail::ResetCode("33333333".into()));
        assert!(file().contains("33333333"));
        drop(outbox);
        assert!(!path.exists());
    }
}
