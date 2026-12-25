//! Where a request comes from when there are proxies in front of the server.
use std::net::IpAddr;
use tonic::metadata::MetadataMap;

/// This computer or its local network.
pub fn is_near(address: IpAddr) -> bool {
    match address.to_canonical() {
        IpAddr::V4(address) => address.is_loopback() || address.is_private(),
        IpAddr::V6(address) => address.is_loopback(),
    }
}

/// Address ranges whose word is taken for the address of a client. Empty by default: any
/// client can write any header.
#[derive(Clone, Debug, Default)]
pub struct TrustedProxies {
    ranges: Vec<(IpAddr, u8)>,
    header: String,
}
impl TrustedProxies {
    /// Addresses like `10.0.0.5` or ranges like `10.0.0.0/8`.
    pub fn new(ranges: &[String], header: &str) -> Option<Self> {
        let header = header.to_ascii_lowercase();
        tonic::metadata::AsciiMetadataKey::from_bytes(header.as_bytes()).ok()?;
        let ranges = ranges
            .iter()
            .map(|text| range(text))
            .collect::<Option<_>>()?;
        Some(Self { ranges, header })
    }
    pub fn contains(&self, address: IpAddr) -> bool {
        let address = address.to_canonical();
        self.ranges.iter().any(|(network, bits)| {
            let (a, b, width) = match (address, network) {
                (IpAddr::V4(a), IpAddr::V4(b)) => {
                    (u128::from(u32::from(a)), u128::from(u32::from(*b)), 32)
                }
                (IpAddr::V6(a), IpAddr::V6(b)) => (u128::from(a), u128::from(*b), 128),
                _ => return false,
            };
            (a ^ b).checked_shr(width - u32::from(*bits)).unwrap_or(0) == 0
        })
    }
    /// The nearest address that is not one of our proxies. Every proxy appends whom it saw, so
    /// the list is read from its end and whatever a client put in front is never reached.
    pub fn client(&self, peer: Option<IpAddr>, metadata: &MetadataMap) -> Option<IpAddr> {
        let mut client = peer?;
        if !self.contains(client) {
            return Some(client);
        }
        let named: Vec<&str> = metadata
            .get_all(self.header.as_str())
            .iter()
            // Something unreadable ends the search there, like any other nonsense.
            .flat_map(|value| value.to_str().unwrap_or("?").split(','))
            .collect();
        for text in named.into_iter().rev() {
            let Some(address) = address(text.trim()) else {
                break;
            };
            client = address;
            if !self.contains(client) {
                break;
            }
        }
        Some(client)
    }
}
/// Some proxies add the port.
fn address(text: &str) -> Option<IpAddr> {
    let with_port = || Some(text.parse::<std::net::SocketAddr>().ok()?.ip());
    text.parse().ok().or_else(with_port)
}
fn range(text: &str) -> Option<(IpAddr, u8)> {
    let (address, bits) = match text.split_once('/') {
        Some((address, bits)) => (address, Some(bits.parse::<u8>().ok()?)),
        None => (text, None),
    };
    let address: IpAddr = address.parse().ok()?;
    let width = if address.is_ipv4() { 32 } else { 128 };
    let bits = bits.unwrap_or(width);
    // Everybody is no proxy; that is how the limits get switched off by mistake.
    (1..=width).contains(&bits).then_some((address, bits))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn proxies(ranges: &[&str]) -> TrustedProxies {
        let ranges: Vec<_> = ranges.iter().map(|r| (*r).to_owned()).collect();
        TrustedProxies::new(&ranges, "X-Forwarded-For").unwrap()
    }
    fn client(proxies: &TrustedProxies, peer: &str, headers: &[&str]) -> String {
        let mut metadata = MetadataMap::new();
        for header in headers {
            metadata.append("x-forwarded-for", header.parse().unwrap());
        }
        let peer = Some(peer.parse().unwrap());
        proxies.client(peer, &metadata).unwrap().to_string()
    }
    #[test]
    fn nobody_is_believed_by_default() {
        let none = TrustedProxies::default();
        assert_eq!(client(&none, "127.0.0.1", &["203.0.113.9"]), "127.0.0.1");
        let other = proxies(&["10.0.0.0/8"]);
        assert_eq!(client(&other, "192.0.2.1", &["203.0.113.9"]), "192.0.2.1");
    }
    #[test]
    fn only_what_our_own_proxies_added_counts() {
        let ours = proxies(&["10.0.0.0/8", "2001:db8::/32"]);
        assert_eq!(client(&ours, "10.1.2.3", &["203.0.113.9"]), "203.0.113.9");
        // The client invented the first ones.
        let forged = ["1.1.1.1, 10.9.9.9", "203.0.113.9, 10.0.0.7"];
        assert_eq!(client(&ours, "10.1.2.3", &forged), "203.0.113.9");
        assert_eq!(
            client(&ours, "::ffff:10.1.2.3", &["203.0.113.9:80"]),
            "203.0.113.9"
        );
        assert_eq!(
            client(&ours, "2001:db8::1", &["203.0.113.9"]),
            "203.0.113.9"
        );
        // Nothing usable: the last address known for certain.
        assert_eq!(client(&ours, "10.1.2.3", &[]), "10.1.2.3");
        assert_eq!(
            client(&ours, "10.1.2.3", &["203.0.113.9, junk"]),
            "10.1.2.3"
        );
    }
    #[test]
    fn wrong_ranges_are_refused() {
        for wrong in [
            "",
            "10.0.0.0/33",
            "10.0.0.0/0",
            "::/0",
            "::/129",
            "proxy",
            "10.0.0.0/x",
        ] {
            assert!(
                TrustedProxies::new(&[wrong.into()], "x-forwarded-for").is_none(),
                "{wrong}"
            );
        }
        assert!(TrustedProxies::new(&[], "no spaces").is_none());
    }
    proptest! {
        #[test]
        fn a_client_cannot_choose_its_address(forged in "[ -~]{0,60}") {
            let ours = proxies(&["10.0.0.0/8"]);
            let header = format!("{forged}, 203.0.113.9");
            prop_assert_eq!(client(&ours, "10.1.2.3", &[&header]), "203.0.113.9");
        }
    }
}
