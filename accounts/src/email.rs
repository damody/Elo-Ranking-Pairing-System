//! Email addresses as players type them.
use unicode_normalization::UnicodeNormalization;
use zeroize::Zeroizing;

/// A normalised address. No `Debug` or `Display`: it must not end up in a log.
#[derive(Clone)]
pub struct Email(Zeroizing<String>);

impl Email {
    /// Accepts what looks like an address; whether it exists is shown by the code sent to it.
    /// Upper and lower case count as the same address.
    pub fn parse(text: &str) -> Option<Self> {
        if text.len() > 1000 {
            return None;
        }
        let text: String = text.trim().nfkc().collect::<String>().to_lowercase();
        let (name, domain) = text.rsplit_once('@')?;
        let clean = |part: &str| {
            !part.is_empty()
                && !part.starts_with('.')
                && !part.ends_with('.')
                && !part.contains("..")
                && !part.chars().any(|c| {
                    c.is_whitespace() || c.is_control() || matches!(c, '<' | '>' | '"' | ',' | ';')
                })
        };
        let domain_ok = domain.contains('.')
            && domain
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '.' | '-'));
        (text.len() <= 254
            && name.len() <= 64
            && clean(name)
            && !name.contains('@')
            && clean(domain)
            && domain_ok)
            .then(|| Self(Zeroizing::new(text.clone())))
    }
    /// An address that was normalised before it was stored.
    pub(crate) fn stored(text: String) -> Self {
        Self(Zeroizing::new(text))
    }
    /// For the mail service, the fingerprint and the encrypted copy only.
    pub fn as_str(&self) -> &str {
        &self.0
    }
    /// The mailbox behind the usual kinds of aliases. Only for counting mails: the account
    /// belongs to the address as typed.
    pub(crate) fn mailbox(&self) -> Self {
        let (name, domain) = self.0.rsplit_once('@').unwrap_or((&self.0, ""));
        let name = name.split('+').next().unwrap_or_default();
        Self(Zeroizing::new(match domain {
            "gmail.com" | "googlemail.com" => format!("{}@gmail.com", name.replace('.', "")),
            _ => format!("{name}@{domain}"),
        }))
    }
    pub(crate) fn name(&self) -> &str {
        self.0.split('@').next().unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aliases_lead_to_one_mailbox() {
        let mailbox = |text| Email::parse(text).unwrap().mailbox().as_str().to_owned();
        assert_eq!(mailbox("a+1@example.com"), "a@example.com");
        assert_eq!(mailbox("a.b@example.com"), "a.b@example.com");
        assert_eq!(mailbox("a.b+x@googlemail.com"), "ab@gmail.com");
    }
    #[test]
    fn addresses_are_normalised_and_checked() {
        let same = [
            " Player@Example.com ",
            "player@example.COM",
            "ｐlayer@example.com",
        ];
        for text in same {
            assert_eq!(Email::parse(text).unwrap().as_str(), "player@example.com");
        }
        for wrong in [
            "",
            "player",
            "@example.com",
            "player@",
            "player@localhost",
            "a b@example.com",
            "a@b@example.com",
            "a@example..com",
            "a@example.com\r\nBcc: b@example.com",
            "<a@example.com>",
        ] {
            assert!(Email::parse(wrong).is_none(), "{wrong:?}");
        }
        assert!(Email::parse(&format!("{}@example.com", "x".repeat(65))).is_none());
        assert!(Email::parse(&"x@".repeat(100_000)).is_none());
    }
}
