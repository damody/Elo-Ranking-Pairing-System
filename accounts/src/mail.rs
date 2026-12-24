//! Sending mail. A real service implements [`Mailer`]; [`Outbox`] is for one's own machine.
use crate::email::Email;
use std::{io::Write, path::PathBuf, sync::Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Purpose {
    Register,
    ResetPassword,
}
/// What to write to a player. The mailer chooses the words.
pub enum Mail {
    RegisterCode(String),
    ResetCode(String),
    /// Somebody tried to sign up with an address that already has an account.
    AlreadyRegistered,
}
impl Mail {
    pub(crate) fn code(purpose: Purpose, code: String) -> Self {
        match purpose {
            Purpose::Register => Self::RegisterCode(code),
            Purpose::ResetPassword => Self::ResetCode(code),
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
            Self::AlreadyRegistered => (
                "這個信箱已經註冊過",
                format!("有人想用這個信箱註冊，但它已經有帳號了。忘記密碼時，請在登入畫面選「忘記密碼」。\n{IGNORE}\n"),
            ),
        }
    }
}
/// Must return at once and send in the background. Failures may be logged, but never with the
/// address or the text.
pub trait Mailer: Send + Sync + 'static {
    fn send(&self, to: Email, mail: Mail);
}
/// Writes mails to a file instead of sending them. Development only: the file holds
/// addresses and codes.
pub struct Outbox {
    path: PathBuf,
    writing: Mutex<()>,
}
impl Outbox {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            writing: Mutex::new(()),
        }
    }
}
impl Mailer for Outbox {
    fn send(&self, to: Email, mail: Mail) {
        let _writing = self.writing.lock();
        let (subject, text) = mail.text();
        let written = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .and_then(|mut file| {
                write!(file, "To: {}\nSubject: {subject}\n\n{text}\n", to.as_str())
            });
        if let Err(error) = written {
            tracing::error!(kind = ?error.kind(), "the mail outbox could not be written");
        }
    }
}
