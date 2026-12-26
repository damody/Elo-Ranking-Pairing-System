//! Sign-up and login with an email address and a password.
//!
//! The token of a [`Login`] is the `auth_token` for [`crate::Client::connect`]. Keep it in the
//! system's credential store, never in a settings file or a log, and never keep the password.
use crate::{api, channel, ConnectOptions, Error};
use erps_proto::v1::{self as pb, account_service_client::AccountServiceClient};
use tonic::transport::Channel;

#[derive(Clone)]
pub struct AccountClient {
    rpc: AccountServiceClient<Channel>,
}
#[derive(Clone, PartialEq, Eq)]
pub struct Login {
    pub player_id: String,
    pub token: String,
    /// The player has to type the password again after this, or after 30 days without playing.
    pub expires_at_ms: i64,
    /// The account is from before the age was asked: ask it now and send it with
    /// [`AccountClient::tell_age`]. Queueing is refused until then.
    pub age_needed: bool,
}
impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Login")
            .field("player_id", &self.player_id)
            .field("expires_at_ms", &self.expires_at_ms)
            .field("age_needed", &self.age_needed)
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeFor {
    Register,
    ResetPassword,
}
/// Asked before anything else at sign-up. Players under 13 cannot sign up: send nothing at all
/// for them, not even their address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Age {
    Under13,
    /// 13 to 17.
    Teen {
        guardian_agreed: bool,
    },
    Adult,
}
impl Age {
    fn parts(self) -> (i32, bool) {
        let (band, guardian_agreed) = match self {
            Self::Under13 => (pb::AgeBand::Under13, false),
            Self::Teen { guardian_agreed } => (pb::AgeBand::AgeBand13To17, guardian_agreed),
            Self::Adult => (pb::AgeBand::Adult, false),
        };
        (band as i32, guardian_agreed)
    }
}
/// Why a request was refused, for the text to show.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Not an email address.
    Email,
    /// Shorter than ten characters, too common, or the address itself.
    WeakPassword,
    /// Address or password; the server does not say which.
    WrongLogin,
    /// The old password of a logged-in player.
    WrongPassword,
    /// Wrong, used or older than 15 minutes.
    WrongCode,
    /// Log in again.
    LoginExpired,
    TooManyAttempts {
        retry_after_seconds: u64,
    },
    /// The server cannot send mail, so there is no sign-up.
    SignUpClosed,
    /// Under 13.
    TooYoung,
    /// From 13 to 17 a guardian has to agree.
    GuardianNeeded,
    /// Deleting has to wait for the end of the match.
    InMatch,
    /// No connection, or the server is overloaded: try again later.
    Unavailable,
}
impl Refusal {
    pub fn of(error: &Error) -> Self {
        match error.reason().unwrap_or_default() {
            "email" => Self::Email,
            "weak-password" => Self::WeakPassword,
            "wrong-login" => Self::WrongLogin,
            "wrong-password" => Self::WrongPassword,
            "wrong-code" => Self::WrongCode,
            "login-expired" => Self::LoginExpired,
            "too-many" => Self::TooManyAttempts {
                retry_after_seconds: retry_after(error).unwrap_or(60),
            },
            "no-mail" => Self::SignUpClosed,
            "too-young" => Self::TooYoung,
            "guardian-needed" => Self::GuardianNeeded,
            "in-match" => Self::InMatch,
            _ => Self::Unavailable,
        }
    }
}

/// Why a name was not taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameRefusal {
    /// Shorter than 2 characters, or longer than 16 letters or 8 Chinese characters.
    Length,
    /// Something else than Chinese, Japanese, Korean, English letters, digits, `_-.·` and
    /// single spaces inside.
    Characters,
    /// Not allowed by the operator.
    Blocked,
    /// Somebody has it, or one that looks the same.
    Taken,
    /// The last change is less than 30 days ago.
    TooSoon {
        retry_after_seconds: u64,
    },
    Other(Refusal),
}
impl NameRefusal {
    pub fn of(error: &Error) -> Self {
        match error.reason().unwrap_or_default() {
            "name-length" => Self::Length,
            "name-characters" => Self::Characters,
            "name-blocked" => Self::Blocked,
            "name-taken" => Self::Taken,
            "name-too-soon" => Self::TooSoon {
                retry_after_seconds: retry_after(error).unwrap_or(60),
            },
            _ => Self::Other(Refusal::of(error)),
        }
    }
}
/// What other players see of this one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Name {
    /// Nothing until the player chose one.
    pub name: Option<String>,
    /// From when on another one can be chosen; 0 is now.
    pub next_change_ms: i64,
}

fn retry_after(error: &Error) -> Option<u64> {
    let Error::Rpc(status) = error else {
        return None;
    };
    let seconds = status.metadata().get("erps-retry-after-seconds")?;
    seconds.to_str().ok()?.parse().ok()
}
fn login(response: pb::LoginResponse) -> Login {
    Login {
        player_id: response.player_id,
        token: response.login_token,
        expires_at_ms: response.expires_at_ms,
        age_needed: response.age_needed,
    }
}
impl AccountClient {
    /// `auth_token` of the options is not used.
    pub async fn connect(options: &ConnectOptions) -> Result<Self, Error> {
        Ok(Self {
            rpc: AccountServiceClient::new(channel(options).await?),
        })
    }
    /// Asks for a code by mail; returns for how many seconds it will be good. The answer does
    /// not tell whether the address has an account, so say "if this address can be used ...".
    pub async fn request_code(&mut self, email: &str, purpose: CodeFor) -> Result<u32, Error> {
        let purpose = match purpose {
            CodeFor::Register => pb::CodePurpose::Register,
            CodeFor::ResetPassword => pb::CodePurpose::ResetPassword,
        };
        let request = pb::CodeRequest {
            api: Some(api()),
            email: email.into(),
            purpose: purpose as i32,
        };
        let response = self.rpc.request_code(request).await?.into_inner();
        Ok(response.expires_in_seconds)
    }
    fn new_password(email: &str, code: &str, password: &str) -> pb::NewPasswordRequest {
        pb::NewPasswordRequest {
            api: Some(api()),
            email: email.into(),
            code: code.into(),
            password: password.into(),
            ..Default::default()
        }
    }
    pub async fn register(
        &mut self,
        email: &str,
        code: &str,
        password: &str,
        age: Age,
    ) -> Result<Login, Error> {
        let mut request = Self::new_password(email, code, password);
        (request.age, request.guardian_agreed) = age.parts();
        Ok(login(self.rpc.register(request).await?.into_inner()))
    }
    /// Also logs every other device out.
    pub async fn reset_password(
        &mut self,
        email: &str,
        code: &str,
        password: &str,
    ) -> Result<Login, Error> {
        let request = Self::new_password(email, code, password);
        Ok(login(self.rpc.reset_password(request).await?.into_inner()))
    }
    pub async fn login(&mut self, email: &str, password: &str) -> Result<Login, Error> {
        let request = pb::LoginRequest {
            api: Some(api()),
            email: email.into(),
            password: password.into(),
        };
        Ok(login(self.rpc.login(request).await?.into_inner()))
    }
    /// Logs every device out. Replace the stored token by the new one and connect again.
    pub async fn change_password(
        &mut self,
        token: &str,
        old: &str,
        new: &str,
    ) -> Result<Login, Error> {
        let request = pb::ChangePasswordRequest {
            api: Some(api()),
            login_token: token.into(),
            old_password: old.into(),
            new_password: new.into(),
        };
        Ok(login(self.rpc.change_password(request).await?.into_inner()))
    }
    /// Ends this login, or with `everywhere` all of them.
    pub async fn logout(&mut self, token: &str, everywhere: bool) -> Result<(), Error> {
        let request = pb::LogoutRequest {
            api: Some(api()),
            login_token: token.into(),
            everywhere,
        };
        self.rpc.logout(request).await?;
        Ok(())
    }
    /// Asks for a code sent to the new address; returns for how many seconds it will be good.
    /// If that address already has an account it gets a letter saying so instead, which the
    /// answer does not tell.
    pub async fn request_email_change(
        &mut self,
        token: &str,
        password: &str,
        new_email: &str,
    ) -> Result<u32, Error> {
        let request = pb::EmailChangeCodeRequest {
            api: Some(api()),
            login_token: token.into(),
            password: password.into(),
            new_email: new_email.into(),
        };
        let response = self.rpc.request_email_change(request).await?.into_inner();
        Ok(response.expires_in_seconds)
    }
    /// Player, ratings, password and logins stay the same. The old address is told.
    pub async fn change_email(
        &mut self,
        token: &str,
        new_email: &str,
        code: &str,
    ) -> Result<(), Error> {
        let request = pb::EmailChangeRequest {
            api: Some(api()),
            login_token: token.into(),
            new_email: new_email.into(),
            code: code.into(),
        };
        self.rpc.change_email(request).await?;
        Ok(())
    }
    /// Everything the server stores of the player, as JSON text to save as a file. It holds
    /// the email address.
    pub async fn export_data(&mut self, token: &str, password: &str) -> Result<String, Error> {
        let request = pb::ExportRequest {
            api: Some(api()),
            login_token: token.into(),
            password: password.into(),
        };
        Ok(self.rpc.export_data(request).await?.into_inner().document)
    }
    /// Whether the age of this account was never asked. For a player who comes back with a
    /// stored token; a new [`Login`] says it by itself.
    pub async fn age_needed(&mut self, token: &str) -> Result<bool, Error> {
        self.age(token, (0, false)).await
    }
    /// Tells it, under the same rules as at sign-up. It cannot be changed later. As there, send
    /// nothing for players under 13; they can only delete the account.
    pub async fn tell_age(&mut self, token: &str, age: Age) -> Result<(), Error> {
        self.age(token, age.parts()).await.map(drop)
    }
    async fn age(
        &mut self,
        token: &str,
        (age, guardian_agreed): (i32, bool),
    ) -> Result<bool, Error> {
        let request = pb::AgeRequest {
            api: Some(api()),
            login_token: token.into(),
            age,
            guardian_agreed,
        };
        Ok(self.rpc.age(request).await?.into_inner().needed)
    }
    pub async fn name(&mut self, token: &str) -> Result<Name, Error> {
        self.names(token, None).await
    }
    /// The first name can be chosen at any time, the next 30 days later: say so before asking.
    /// The answer has the name as it was stored, without spaces around it and with ordinary
    /// instead of full-width letters. See [`NameRefusal::of`] for the errors.
    pub async fn rename(&mut self, token: &str, name: &str) -> Result<Name, Error> {
        self.names(token, Some(name.into())).await
    }
    async fn names(&mut self, token: &str, name: Option<String>) -> Result<Name, Error> {
        let request = pb::NameRequest {
            api: Some(api()),
            login_token: token.into(),
            name,
        };
        let answer = self.rpc.name(request).await?.into_inner();
        Ok(Name {
            name: answer.name,
            next_change_ms: answer.next_change_ms,
        })
    }
    /// Deletes account, ratings and block list for good.
    pub async fn delete_account(&mut self, token: &str, password: &str) -> Result<(), Error> {
        let request = pb::DeleteAccountRequest {
            api: Some(api()),
            login_token: token.into(),
            password: password.into(),
        };
        self.rpc.delete_account(request).await?;
        Ok(())
    }
}
