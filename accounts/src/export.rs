//! Everything the server knows about one player, as a file for the player to keep.
use crate::Age;
use serde::Serialize;

/// What the matchmaking side stores of a player.
#[derive(Serialize)]
pub struct Play {
    #[serde(rename = "評分")]
    pub modes: Vec<Mode>,
    #[serde(rename = "信用分")]
    pub credit: u8,
    #[serde(rename = "近期違規次數")]
    pub violations: u32,
    #[serde(rename = "扣分後已完成場數")]
    pub completed_since_violation: u32,
    #[serde(rename = "暫停配對到")]
    pub suspended_until: Option<String>,
    #[serde(rename = "封鎖名單")]
    pub blocked: Vec<Blocked>,
    #[serde(rename = "上一場（最多留一天）")]
    pub last_match: Option<LastMatch>,
}
#[derive(Serialize)]
pub struct LastMatch {
    #[serde(rename = "對局編號")]
    pub id: String,
    #[serde(rename = "結束時間")]
    pub ended: String,
    #[serde(rename = "結果")]
    pub result: &'static str,
    #[serde(rename = "被記為中途離開")]
    pub left: bool,
}
#[derive(Serialize)]
pub struct Mode {
    #[serde(rename = "模式")]
    pub name: &'static str,
    #[serde(rename = "分數")]
    pub rating: i32,
    #[serde(rename = "完成場數")]
    pub completed: u32,
}
#[derive(Serialize)]
pub struct Blocked {
    #[serde(rename = "玩家編號")]
    pub player: String,
    #[serde(rename = "你寫的說明")]
    pub label: String,
}
#[derive(Serialize)]
pub(crate) struct Document {
    #[serde(rename = "說明")]
    pub notes: &'static [&'static str],
    #[serde(rename = "產生時間")]
    pub made: String,
    #[serde(rename = "玩家編號")]
    pub player: String,
    #[serde(rename = "信箱")]
    pub email: Option<String>,
    #[serde(rename = "帳號建立日期")]
    pub created: String,
    #[serde(rename = "年齡範圍")]
    pub age: &'static str,
    #[serde(rename = "顯示名稱")]
    pub name: Option<String>,
    #[serde(rename = "登入中的裝置")]
    pub logins: Vec<Device>,
    #[serde(flatten)]
    pub play: Play,
}
#[derive(Serialize)]
pub(crate) struct Device {
    #[serde(rename = "登入時間")]
    pub since: String,
    #[serde(rename = "最後使用（一天內不重複記）")]
    pub used: String,
}
pub(crate) const NOTES: &[&str] = &[
    "這是帳號與配對服務存的資料，時間都是世界協調時間（UTC），台灣時間要加 8 小時。",
    "密碼與登入憑證只存無法還原的計算結果，不列出來。",
    "防止猜密碼用的嘗試次數只存指紋，最長 30 天，不列出來。",
    "對局紀錄不在這裡，由對局主機保存。",
    "這個檔有你的信箱，請自己收好。",
];

pub(crate) fn age(age: Option<Age>) -> &'static str {
    match age {
        Some(Age::Adult) => "填寫時已滿 18 歲",
        Some(Age::TeenGuardianAgreed) => "填寫時 13 到 17 歲，並表示監護人同意",
        None => "沒有問過",
    }
}
/// Like `2026-12-25 07:05`.
pub fn time(ms: u64) -> String {
    let minutes = ms / 60_000;
    let (hour, minute) = (minutes / 60 % 24, minutes % 60);
    format!("{} {hour:02}:{minute:02}", date(ms / 86_400_000))
}
/// The date of a day counted from 1970.
pub fn date(day: u64) -> String {
    // Years are counted from March, so that the leap day is the last of its year.
    let day = day + 719_468;
    let (era, day) = (day / 146_097, day % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let (month, next) = if month < 10 {
        (month + 3, 0)
    } else {
        (month - 9, 1)
    };
    format!("{:04}-{month:02}-{day:02}", era * 400 + year + next)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dates_and_times() {
        for (day, text) in [
            (0, "1970-01-01"),
            (59, "1970-03-01"),
            (11_016, "2000-02-29"),
            (11_017, "2000-03-01"),
            (20_812, "2026-12-25"),
            (47_540, "2100-02-28"),
            (47_541, "2100-03-01"),
        ] {
            assert_eq!(date(day), text);
        }
        assert_eq!(time(20_812 * 86_400_000 + 425 * 60_000), "2026-12-25 07:05");
    }
}
