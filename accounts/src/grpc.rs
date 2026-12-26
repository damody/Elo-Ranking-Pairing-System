//! The account service as the game's lobby sees it.
use crate::{mail::Purpose, Accounts, Age, Error, Login};
use erps_proto::v1::{self as pb, account_service_server::AccountService};
use std::{net::IpAddr, sync::Arc};
use tonic::{metadata::MetadataMap, Request, Response, Status};
use uuid::Uuid;

/// Stable name of an error for the client, next to a text for developers.
pub const REASON: &str = "erps-reason";
pub const RETRY_AFTER: &str = "erps-retry-after-seconds";

/// What the matchmaking side has to do when a login or an account ends.
#[async_trait::async_trait]
pub trait Players: Send + Sync + 'static {
    /// Closes the player's connections; a running match goes on.
    async fn end_sessions(&self, player: Uuid);
    /// Deletes everything known about a player, or refuses while they are in a match. When it
    /// returns, that is stored, and the player cannot connect before `admit`.
    async fn forget(&self, player: Uuid) -> Result<(), Status>;
    /// Everything stored about a player.
    async fn play(&self, player: Uuid) -> Result<crate::export::Play, Status>;
    /// The player has a new name.
    async fn renamed(&self, player: Uuid);
    /// The deletion is over, successful or not.
    async fn admit(&self, player: Uuid);
}
/// Finds out who is asking, given the peer of the connection. A proxy in between may name the
/// real one in the metadata, which only the server's settings can say.
pub type Source = Arc<dyn Fn(Option<IpAddr>, &MetadataMap) -> Option<IpAddr> + Send + Sync>;

pub struct AccountGrpc {
    accounts: Arc<Accounts>,
    players: Arc<dyn Players>,
    source: Source,
}
impl AccountGrpc {
    pub fn new(accounts: Arc<Accounts>, players: Arc<dyn Players>, source: Source) -> Self {
        Self {
            accounts,
            players,
            source,
        }
    }
    fn source<T>(&self, request: &Request<T>) -> Option<IpAddr> {
        let peer = request.remote_addr().map(|address| address.ip());
        (self.source)(peer, request.metadata())
    }
}

impl From<Error> for Status {
    fn from(error: Error) -> Self {
        let text = error.to_string();
        let (mut status, reason) = match &error {
            Error::Email => (Self::invalid_argument(text), "email"),
            Error::WeakPassword(_) => (Self::invalid_argument(text), "weak-password"),
            Error::TooYoung => (Self::failed_precondition(text), "too-young"),
            Error::GuardianNeeded => (Self::failed_precondition(text), "guardian-needed"),
            Error::WrongLogin => (Self::unauthenticated(text), "wrong-login"),
            Error::WrongPassword => (Self::permission_denied(text), "wrong-password"),
            Error::WrongCode => (Self::failed_precondition(text), "wrong-code"),
            Error::LoginExpired => (Self::unauthenticated(text), "login-expired"),
            Error::TooMany { .. } => (Self::resource_exhausted(text), "too-many"),
            Error::NameLength => (Self::invalid_argument(text), "name-length"),
            Error::NameCharacters => (Self::invalid_argument(text), "name-characters"),
            Error::NameBlocked => (Self::invalid_argument(text), "name-blocked"),
            Error::NameTaken => (Self::already_exists(text), "name-taken"),
            Error::NameTooSoon { .. } => (Self::failed_precondition(text), "name-too-soon"),
            Error::Busy => (Self::resource_exhausted(text), "busy"),
            Error::NoMail => (Self::unavailable(text), "no-mail"),
            Error::Storage => (Self::unavailable(text), "unavailable"),
        };
        let reason = tonic::metadata::MetadataValue::from_static(reason);
        status.metadata_mut().insert(REASON, reason);
        if let Error::TooMany {
            retry_after_seconds,
        }
        | Error::NameTooSoon {
            retry_after_seconds,
        } = error
        {
            let seconds = tonic::metadata::MetadataValue::from(retry_after_seconds);
            status.metadata_mut().insert(RETRY_AFTER, seconds);
        }
        status
    }
}
fn check(api: Option<&pb::ApiVersion>) -> Result<(), Status> {
    match api {
        Some(api) if api.major == 1 => Ok(()),
        _ => Err(Status::failed_precondition("unsupported API major version")),
    }
}
/// Finishes work that must not stop halfway because the caller hung up.
async fn finish<T: Send + 'static>(
    work: impl std::future::Future<Output = Result<T, Status>> + Send + 'static,
) -> Result<T, Status> {
    tokio::spawn(work)
        .await
        .map_err(|_| Status::internal("the request failed"))?
}
fn answer(login: Login) -> Response<pb::LoginResponse> {
    Response::new(pb::LoginResponse {
        player_id: login.player.to_string(),
        login_token: login.token,
        expires_at_ms: login.expires_ms as i64,
        age_needed: login.age_needed,
    })
}
/// Nothing if the request names no age. Nothing about the younger ones may be stored, logged or
/// counted.
fn age(band: i32, guardian_agreed: bool) -> Result<Option<Age>, Status> {
    match pb::AgeBand::try_from(band) {
        Ok(pb::AgeBand::Adult) => Ok(Some(Age::Adult)),
        Ok(pb::AgeBand::AgeBand13To17) if guardian_agreed => Ok(Some(Age::TeenGuardianAgreed)),
        Ok(pb::AgeBand::AgeBand13To17) => Err(Error::GuardianNeeded.into()),
        Ok(pb::AgeBand::Under13) => Err(Error::TooYoung.into()),
        Ok(pb::AgeBand::Unspecified) => Ok(None),
        Err(_) => Err(Status::invalid_argument("unknown age")),
    }
}

#[tonic::async_trait]
impl AccountService for AccountGrpc {
    async fn request_code(
        &self,
        request: Request<pb::CodeRequest>,
    ) -> Result<Response<pb::CodeResponse>, Status> {
        let source = self.source(&request);
        let request = request.into_inner();
        check(request.api.as_ref())?;
        let purpose = match pb::CodePurpose::try_from(request.purpose) {
            Ok(pb::CodePurpose::Register) => Purpose::Register,
            Ok(pb::CodePurpose::ResetPassword) => Purpose::ResetPassword,
            _ => return Err(Status::invalid_argument("purpose is required")),
        };
        self.accounts
            .request_code(&request.email, purpose, source)
            .await?;
        Ok(Response::new(pb::CodeResponse {
            expires_in_seconds: (crate::CODE_LIFETIME_MS / 1000) as u32,
        }))
    }
    async fn register(
        &self,
        request: Request<pb::NewPasswordRequest>,
    ) -> Result<Response<pb::LoginResponse>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        // Before anything else, so that a refusal leaves no trace.
        let age = age(r.age, r.guardian_agreed)?
            .ok_or_else(|| Status::invalid_argument("the age is required"))?;
        let login = self
            .accounts
            .register(&r.email, &r.code, &r.password, age, source)
            .await?;
        Ok(answer(login))
    }
    async fn reset_password(
        &self,
        request: Request<pb::NewPasswordRequest>,
    ) -> Result<Response<pb::LoginResponse>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let (accounts, players) = (self.accounts.clone(), self.players.clone());
        finish(async move {
            let login = accounts
                .reset_password(&r.email, &r.code, &r.password, source)
                .await?;
            players.end_sessions(login.player).await;
            Ok(answer(login))
        })
        .await
    }
    async fn login(
        &self,
        request: Request<pb::LoginRequest>,
    ) -> Result<Response<pb::LoginResponse>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let login = self.accounts.login(&r.email, &r.password, source).await?;
        Ok(answer(login))
    }
    async fn change_password(
        &self,
        request: Request<pb::ChangePasswordRequest>,
    ) -> Result<Response<pb::LoginResponse>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let (accounts, players) = (self.accounts.clone(), self.players.clone());
        finish(async move {
            let login = accounts
                .change_password(&r.login_token, &r.old_password, &r.new_password, source)
                .await?;
            players.end_sessions(login.player).await;
            Ok(answer(login))
        })
        .await
    }
    async fn logout(
        &self,
        request: Request<pb::LogoutRequest>,
    ) -> Result<Response<pb::AccountResult>, Status> {
        let r = request.into_inner();
        check(r.api.as_ref())?;
        // A player has one matchmaking connection at a time, so there is no telling which
        // device it belongs to: end it in any case, the others connect again.
        let (accounts, players) = (self.accounts.clone(), self.players.clone());
        finish(async move {
            if let Some(player) = accounts.logout(&r.login_token, r.everywhere).await? {
                players.end_sessions(player).await;
            }
            Ok(Response::new(pb::AccountResult {}))
        })
        .await
    }
    async fn request_email_change(
        &self,
        request: Request<pb::EmailChangeCodeRequest>,
    ) -> Result<Response<pb::CodeResponse>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        self.accounts
            .request_email_change(&r.login_token, &r.password, &r.new_email, source)
            .await?;
        Ok(Response::new(pb::CodeResponse {
            expires_in_seconds: (crate::CODE_LIFETIME_MS / 1000) as u32,
        }))
    }
    async fn change_email(
        &self,
        request: Request<pb::EmailChangeRequest>,
    ) -> Result<Response<pb::AccountResult>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let accounts = self.accounts.clone();
        // Or the old address might not hear of it.
        finish(async move {
            accounts
                .change_email(&r.login_token, &r.new_email, &r.code, source)
                .await?;
            Ok(Response::new(pb::AccountResult {}))
        })
        .await
    }
    async fn export_data(
        &self,
        request: Request<pb::ExportRequest>,
    ) -> Result<Response<pb::ExportResponse>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let play = async |player| self.players.play(player).await;
        let document = self
            .accounts
            .export(&r.login_token, &r.password, source, play)
            .await?;
        Ok(Response::new(pb::ExportResponse { document }))
    }
    async fn age(
        &self,
        request: Request<pb::AgeRequest>,
    ) -> Result<Response<pb::AgeResponse>, Status> {
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let player = self.accounts.player(&r.login_token)?;
        if let Some(age) = age(r.age, r.guardian_agreed)? {
            self.accounts.tell_age(&r.login_token, age).await?;
        }
        Ok(Response::new(pb::AgeResponse {
            needed: self.accounts.age_needed(player),
        }))
    }
    async fn name(
        &self,
        request: Request<pb::NameRequest>,
    ) -> Result<Response<pb::NameResponse>, Status> {
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let (accounts, players) = (self.accounts.clone(), self.players.clone());
        finish(async move {
            let state = match r.name.as_deref() {
                Some(name) => {
                    let state = accounts.rename(&r.login_token, name).await?;
                    players.renamed(accounts.player(&r.login_token)?).await;
                    state
                }
                None => accounts.name_state(&r.login_token).await?,
            };
            Ok(Response::new(pb::NameResponse {
                name: state.name,
                next_change_ms: state.next_change_ms as i64,
            }))
        })
        .await
    }
    async fn delete_account(
        &self,
        request: Request<pb::DeleteAccountRequest>,
    ) -> Result<Response<pb::AccountResult>, Status> {
        let source = self.source(&request);
        let r = request.into_inner();
        check(r.api.as_ref())?;
        let (accounts, players) = (self.accounts.clone(), self.players.clone());
        finish(async move {
            let player = accounts
                .confirm_deletion(&r.login_token, &r.password, source)
                .await?;
            // First the ratings: if that is refused or fails, the player can still try again.
            let deleted = match players.forget(player).await {
                Ok(()) => accounts.delete(player).await.map_err(Status::from),
                Err(status) => Err(status),
            };
            players.admit(player).await;
            deleted.map(|()| Response::new(pb::AccountResult {}))
        })
        .await
    }
}
