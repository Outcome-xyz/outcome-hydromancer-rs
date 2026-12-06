//! The one TLS configuration, for HTTP and WebSocket alike: rustls over
//! aws-lc-rs, offering the post-quantum hybrid key exchange `X25519MLKEM768`
//! first, with the webpki roots.
//!
//! The provider is named rather than taken from the process default: a host
//! may link more than one rustls provider, and rustls then refuses to guess.

use std::sync::Arc;

pub(crate) fn client_config() -> rustls::ClientConfig {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("the aws-lc-rs default provider supports TLS 1.2 and 1.3")
    .with_root_certificates(roots)
    .with_no_client_auth()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn post_quantum_key_exchange_is_offered_first() {
        let config = client_config();
        let first = config.crypto_provider().kx_groups[0].name();
        assert_eq!(first, rustls::NamedGroup::X25519MLKEM768);
    }
}
