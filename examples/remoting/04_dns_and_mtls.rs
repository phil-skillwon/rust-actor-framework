#![forbid(unsafe_code)]

//! Asynchronous DNS hostname resolution (`EndpointAddr::Host`), TLS DNS SNI,
//! ALPN `"raf/1"`, and mandatory mutual TLS (mTLS) authentication using
//! dynamically generated in-memory `rcgen` X.509 certificates
//! (`examples/remoting/04_dns_and_mtls.rs`).
//!
//! Demonstrates:
//! - Generating an in-memory Root CA, server certificate (`SAN = localhost`),
//!   and client certificate (`ClientAuth`) via `rcgen` with zero external files.
//! - Configuring `TlsServerConfig::new(server_id).with_client_ca(ca)` +
//!   `ListenConfig::tls(bind_addr, srv_tls).with_advertised_host("localhost", 0)`.
//! - Connecting via `ConnectConfig::tls_host("localhost", port, client_tls)`
//!   (verifying DNS lookup, SNI `"localhost"`, ALPN `"raf/1"`, and client cert),
//!   while confirming an unauthenticated client without an mTLS cert is rejected!
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,remote,tls" --example remoting_04_dns_and_mtls
//! ```

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose, SanType, date_time_ymd,
};

#[derive(Clone, Debug, WireCodec)]
struct SignPayload {
    document: String,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(
    name = "example.remoting.dns_mtls_vault",
    version = 1,
    codec = "raf_binary",
    remote
)]
enum SecureVaultProto {
    #[request(reply = String)]
    Sign(SignPayload),
}

struct SecureVaultConfig {
    key_id: &'static str,
}

struct SecureVaultActor {
    key_id: &'static str,
}

impl SecureVaultActor {
    #[inline]
    const fn new(cfg: SecureVaultConfig) -> Self {
        Self { key_id: cfg.key_id }
    }
}

impl Actor for SecureVaultActor {
    type Protocol = SecureVaultProto;
}

impl SecureVaultProtoHandler for SecureVaultActor {
    fn handle_sign(&mut self, _ctx: &mut Context<Self>, req: SignPayload) -> String {
        format!("signed[{}]:{}", self.key_id, req.document)
    }
}

struct InMemoryPki {
    ca_cert: Certificate,
    ca_key: KeyPair,
    ca_pem: String,
}

impl InMemoryPki {
    fn generate(cn: &str) -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, cn);
        params.distinguished_name = dn;
        let ca_key = KeyPair::generate().expect("generate CA keypair");
        let ca_cert = params.self_signed(&ca_key).expect("self-sign CA cert");
        let ca_pem = ca_cert.pem();
        Self {
            ca_cert,
            ca_key,
            ca_pem,
        }
    }

    fn issue_cert(&self, sans: Vec<SanType>, eku: ExtendedKeyUsagePurpose) -> (String, String) {
        let mut params = CertificateParams::default();
        params.subject_alt_names = sans;
        params.extended_key_usages = vec![eku];
        params.not_before = date_time_ymd(2024, 1, 1);
        params.not_after = date_time_ymd(2035, 1, 1);
        let key = KeyPair::generate().expect("generate leaf keypair");
        let cert = params
            .signed_by(&key, &self.ca_cert, &self.ca_key)
            .expect("sign leaf cert");
        (cert.pem(), key.serialize_pem())
    }
}

fn secure_node_cfg(name: &str) -> ActorSystemConfig {
    ActorSystemConfig {
        node_name: Some(name.to_owned()),
        application_id: ApplicationId::new(0xE304_5EC0),
        require_application_id_on_open: true,
        ..ActorSystemConfig::default()
    }
}

#[tokio::main]
async fn main() {
    let pki = InMemoryPki::generate("raf-example-mtls-root-ca");
    let (srv_cert, srv_key) = pki.issue_cert(
        vec![
            SanType::DnsName("localhost".try_into().expect("valid DNS SAN")),
            SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            SanType::IpAddress(IpAddr::V6(Ipv6Addr::LOCALHOST)),
        ],
        ExtendedKeyUsagePurpose::ServerAuth,
    );
    let (cli_cert, cli_key) = pki.issue_cert(
        vec![SanType::DnsName(
            "client-alpha.raf.local".try_into().expect("valid DNS SAN"),
        )],
        ExtendedKeyUsagePurpose::ClientAuth,
    );

    let ca_bundle = TlsCaBundle::from_pem(pki.ca_pem.as_bytes()).expect("parse CA PEM");
    let srv_identity =
        TlsIdentity::from_pem(srv_cert.as_bytes(), srv_key.as_bytes()).expect("parse server PEM");
    let cli_identity =
        TlsIdentity::from_pem(cli_cert.as_bytes(), cli_key.as_bytes()).expect("parse client PEM");

    let srv_tls = TlsServerConfig::new(srv_identity).with_client_ca(ca_bundle.clone());
    assert_eq!(srv_tls.alpn_protocols(), &[b"raf/1".to_vec()]);

    let server_sys = ActorSystem::new(secure_node_cfg("vault-mtls-server")).unwrap();
    let authed_client_sys = ActorSystem::new(secure_node_cfg("vault-mtls-client")).unwrap();
    let unauthed_client_sys = ActorSystem::new(secure_node_cfg("vault-unauthed-client")).unwrap();

    // Bind TLS on IPv4 localhost (or dual-stack) and advertise DNS host `"localhost"`.
    let listen_cfg =
        ListenConfig::tls(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), srv_tls)
            .with_advertised_host("localhost", 0);
    let ep = server_sys
        .open(listen_cfg)
        .await
        .expect("open mTLS listener");
    let vault = server_sys
        .spawn_ready(SecureVaultActor::new(SecureVaultConfig {
            key_id: "hsm-key-01",
        }))
        .await
        .unwrap();
    server_sys
        .publish_named("secure_vault", vault, ep)
        .await
        .expect("publish secure_vault");

    // 1. Authenticated mTLS client resolves `"localhost"` via async DNS, verifies
    //    server SAN + SNI `"localhost"` + ALPN `"raf/1"`, and invokes the remote RPC.
    let cli_tls = TlsClientConfig::new(ca_bundle.clone())
        .with_identity(cli_identity)
        .with_server_name("localhost");
    let connect_cfg = ConnectConfig::tls_host("localhost", ep.addr.port(), cli_tls);
    assert!(matches!(
        connect_cfg.endpoint_addr(),
        EndpointAddr::Host { .. }
    ));

    let remote_vault = authed_client_sys
        .remote_lookup::<SecureVaultProto>(connect_cfg, "secure_vault")
        .await
        .expect("authenticated mTLS lookup succeeded");

    let sig = authed_client_sys
        .async_client()
        .mail(SignPayload {
            document: "invoice-2026".to_owned(),
        })
        .request(&remote_vault, Duration::from_secs(5))
        .await
        .expect("mTLS RPC reply");
    assert_eq!(sig, "signed[hsm-key-01]:invoice-2026");
    println!("[authed-client] mTLS + SNI `localhost` RPC succeeded: {sig}");

    // 2. Client WITHOUT a client certificate is strictly rejected by the mTLS server!
    let no_cert_tls = TlsClientConfig::new(ca_bundle).with_server_name("localhost");
    let rejected = unauthed_client_sys
        .remote_lookup::<SecureVaultProto>(ConnectConfig::tls(ep.addr, no_cert_tls), "secure_vault")
        .await;
    assert!(
        rejected.is_err(),
        "mTLS server must reject unauthenticated client"
    );
    println!(
        "[unauthed-client] missing client certificate rejected as expected: {}",
        rejected.unwrap_err()
    );

    unauthed_client_sys.shutdown().await.unwrap();
    authed_client_sys.shutdown().await.unwrap();
    server_sys.shutdown().await.unwrap();
}
