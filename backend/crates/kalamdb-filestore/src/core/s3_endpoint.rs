//! Custom S3 destinations are a deployment decision. An explicit empty list
//! disables them. Unset keeps self-hosted MinIO and Garage configurations.
use std::{env, net::IpAddr};

use url::{Host, Url};

use crate::error::{FilestoreError, Result};

fn denied() -> FilestoreError {
    FilestoreError::Config("Custom S3 endpoint is invalid or disallowed".into())
}

fn blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_unspecified()
                || ip.is_link_local()
                || ip.is_multicast()
                || ip.is_broadcast()
                || ip.octets() == [100, 100, 100, 200]
        },
        IpAddr::V6(ip) => {
            ip.is_unspecified()
                || ip.is_unicast_link_local()
                || ip.is_multicast()
                || ip.segments() == [0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254]
                || ip.to_ipv4_mapped().is_some_and(|v4| blocked_ip(v4.into()))
        },
    }
}

fn parse(endpoint: &str) -> Result<Url> {
    let url = Url::parse(endpoint).map_err(|_| denied())?;
    if !matches!(url.scheme(), "https" | "http")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || endpoint.contains(['\\', '@'])
        || endpoint.chars().any(char::is_whitespace)
        || !endpoint.contains("://")
    {
        return Err(denied());
    }
    let blocked = match url.host().ok_or_else(denied)? {
        Host::Ipv4(ip) => blocked_ip(ip.into()),
        Host::Ipv6(ip) => blocked_ip(ip.into()),
        Host::Domain(name) => matches!(
            name.trim_end_matches('.'),
            "metadata.google.internal" | "metadata.goog" | "instance-data.ec2.internal"
        ),
    };
    if blocked {
        return Err(denied());
    }
    Ok(url)
}

fn check(endpoint: &str, allow_http: bool, allowlist: Option<&str>) -> Result<()> {
    let url = parse(endpoint)?;
    if url.scheme() == "http" && !allow_http {
        return Err(denied());
    }
    if let Some(list) = allowlist {
        let mut allowed = false;
        for entry in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            allowed |= parse(entry)? == url;
        }
        if !allowed {
            return Err(denied());
        }
    }
    Ok(())
}

pub(super) fn validate_endpoint(endpoint: &str, allow_http: bool) -> Result<()> {
    let allowlist = match env::var("KALAMDB_S3_ALLOWED_ENDPOINTS") {
        Ok(list) => Some(list),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => return Err(denied()),
    };
    check(endpoint, allow_http, allowlist.as_deref())
}

#[cfg(test)]
mod tests {
    use super::check;

    #[test]
    fn custom_endpoint_requires_an_exact_match_when_restricted() {
        let allowed = Some("https://store.example, http://garage:3900");
        assert!(check("http://garage:3900", true, allowed).is_ok());
        assert!(check("https://STORE.example:443/", false, allowed).is_ok());
        assert!(check("http://garage:3900", false, allowed).is_err());
        assert!(check("https://store.example:8080", false, allowed).is_err());
        assert!(check("https://store.example.other", false, allowed).is_err());
        assert!(check("https://store.example", false, Some("")).is_err());
        assert!(check("http://localhost:9000", true, None).is_ok());
    }

    #[test]
    fn metadata_and_ambiguous_destinations_are_always_rejected() {
        for endpoint in [
            "http://169.254.169.254",
            "http://[::ffff:169.254.169.254]",
            "http://metadata.google.internal.",
            "http://[fd00:ec2::254]",
            "https://user@store.example",
            "file:///tmp",
            "https://example.org/?x=1",
        ] {
            assert!(check(endpoint, true, Some(endpoint)).is_err());
        }
    }
}
