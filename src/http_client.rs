use std::time::Duration;

use hyper::Request;
use hyper_util::{
    client::legacy::{
        Client, Client as HyperClient, ResponseFuture,
        connect::{Connect, HttpConnector},
    },
    rt::TokioExecutor,
};

use crate::request_body::RequestBody;

/// A trait for underlying HTTP client.
///
/// Firstly, now it is implemented only for
/// `hyper_util::client::legacy::Client`, it's impossible to use another HTTP
/// client.
///
/// Secondly, although it's stable in terms of semver, it will be changed in the
/// future (e.g. to support more runtimes, not only tokio). Thus, prefer to open
/// a feature request instead of implementing this trait manually.
pub trait HttpClient: sealed::Sealed + Send + Sync + 'static {
    fn request(&self, req: Request<RequestBody>) -> ResponseFuture;
}

impl<C> HttpClient for Client<C, RequestBody>
where
    C: Connect + Clone + Send + Sync + 'static,
{
    fn request(&self, req: Request<RequestBody>) -> ResponseFuture {
        self.request(req)
    }
}

impl<C> sealed::Sealed for Client<C, RequestBody> {}

// === Default ===

const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

// ClickHouse uses 3s by default.
// See https://github.com/ClickHouse/ClickHouse/blob/368cb74b4d222dc5472a7f2177f6bb154ebae07a/programs/server/config.xml#L201
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn default() -> impl HttpClient {
    build_http_client(default_connector())
}

fn build_http_client<C: Connect + Clone>(connector: C) -> HyperClient<C, RequestBody> {
    HyperClient::builder(TokioExecutor::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build(connector)
}

#[cfg(feature = "native-tls")]
type DefaultConnector = hyper_tls::HttpsConnector<HttpConnector>;

#[cfg(not(feature = "native-tls"))]
#[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
type DefaultConnector = hyper_rustls::HttpsConnector<HttpConnector>;

#[cfg(not(any(
    feature = "native-tls",
    feature = "rustls-tls-aws-lc",
    feature = "rustls-tls-ring",
)))]
type DefaultConnector = HttpConnector;

fn default_connector() -> DefaultConnector {
    let mut connector = HttpConnector::new();

    // TODO: make configurable in `Client::builder()`.
    connector.set_keepalive(Some(TCP_KEEPALIVE));

    connector.enforce_http(!cfg!(any(
        feature = "native-tls",
        feature = "rustls-tls-aws-lc",
        feature = "rustls-tls-ring",
    )));

    #[cfg(feature = "native-tls")]
    let connector = hyper_tls::HttpsConnector::new_with_connector(connector);

    #[cfg(all(feature = "rustls-tls-aws-lc", not(feature = "native-tls")))]
    let connector =
        prepare_hyper_rustls_connector(connector, rustls::crypto::aws_lc_rs::default_provider());

    #[allow(deprecated)]
    #[cfg(all(
        feature = "rustls-tls-ring",
        not(feature = "rustls-tls-aws-lc"),
        not(feature = "native-tls"),
    ))]
    let connector =
        prepare_hyper_rustls_connector(connector, rustls::crypto::ring::default_provider());

    connector
}

#[cfg(not(feature = "native-tls"))]
#[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
fn prepare_hyper_rustls_connector(
    connector: HttpConnector,
    provider: rustls::crypto::CryptoProvider,
) -> hyper_rustls::HttpsConnector<HttpConnector> {
    #[cfg(not(feature = "rustls-tls-webpki-roots"))]
    #[cfg(not(feature = "rustls-tls-native-roots"))]
    compile_error!(
        "`rustls-tls-aws-lc` and `rustls-tls-ring` features require either \
         `rustls-tls-webpki-roots` or `rustls-tls-native-roots` feature to be enabled"
    );

    #[cfg(feature = "rustls-tls-native-roots")]
    let builder = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_native_roots(provider)
        .unwrap();

    #[cfg(all(
        feature = "rustls-tls-webpki-roots",
        not(feature = "rustls-tls-native-roots")
    ))]
    let builder = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(provider)
        .unwrap();

    builder
        .https_or_http()
        .enable_http1()
        .wrap_connector(connector)
}

mod sealed {
    pub trait Sealed {}
}

#[cfg(test)]
mod tests {
    use crate::error::Error;
    use std::error::Error as StdError;

    /// `<provider>/<region>` of a host name `<id>.<region>.<provider>.clickhouse.cloud`,
    /// else `unknown`.
    fn cloud_location(host: &str) -> String {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let labels: Vec<&str> = host.split('.').collect();
        match labels.as_slice() {
            [id, region, provider, "clickhouse", "cloud"]
                if !id.is_empty() && !region.is_empty() && !provider.is_empty() =>
            {
                format!("{provider}/{region}")
            }
            _ => "unknown".to_owned(),
        }
    }

    /// The text with the password, the host name (without regard to ASCII
    /// case and to a final dot), and each other name with a dot (a DNS name of
    /// a certificate, an IPv4 address) replaced. An IPv6 address stays: the
    /// certificates of Cloud have DNS names, and the connect errors of
    /// `hyper-util` do not show the address.
    fn redacted(text: &str, host: &str, password: &str) -> String {
        let text = if password.is_empty() {
            text.to_owned()
        } else {
            text.replace(password, "<password>")
        };
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let text = if host.is_empty() {
            text
        } else {
            // ASCII lowercase keeps the byte offsets of `text`.
            let lowercase = text.to_ascii_lowercase();
            let mut result = String::with_capacity(text.len());
            let mut end = 0;
            for (start, _) in lowercase.match_indices(host.as_str()) {
                result.push_str(&text[end..start]);
                result.push_str("<host>");
                end = start + host.len();
            }
            result.push_str(&text[end..]);
            result
        };

        let is_name_char = |c: char| c.is_ascii_alphanumeric() || "-_*.".contains(c);
        let mut result = String::with_capacity(text.len());
        let mut name = String::new();
        for c in text.chars().chain(std::iter::once('\0')) {
            if is_name_char(c) {
                name.push(c);
                continue;
            }
            if name.trim_matches('.').contains('.') {
                result.push_str("<name>");
            } else {
                result.push_str(&name);
            }
            name.clear();
            if c != '\0' {
                result.push(c);
            }
        }
        result
    }

    /// The text of an error and of its sources. A source whose text the
    /// text already ends with (an error that shows its source) is left out.
    fn error_chain(err: &(dyn StdError + 'static)) -> String {
        let mut text = err.to_string();
        let mut source = err.source();
        while let Some(cause) = source {
            let cause_text = cause.to_string();
            if !text.ends_with(&cause_text) {
                text.push_str(": ");
                text.push_str(&cause_text);
            }
            source = cause.source();
        }
        text
    }

    /// The code of an error response of the server (`Code: <digits>`), else
    /// `unknown`. The other text of the response is not shown: it can name a
    /// user, a host or an address.
    fn response_code(response: &str) -> &str {
        response
            .split_once("Code: ")
            .and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next())
            .filter(|code| !code.is_empty())
            .unwrap_or("unknown")
    }

    /// What a failure message shows of an error of a query. The text of an
    /// error of the connection or of the URL (`hyper`, `rustls`, I/O, `url`)
    /// is shown with `redacted()`. The text of the other errors can come from
    /// the server (an exception, a header, a type name, data), so only their
    /// kind is shown.
    fn error_text(err: &Error, host: &str, password: &str) -> String {
        match err {
            Error::Network(_) | Error::TimedOut | Error::InvalidParams(_) => {
                redacted(&error_chain(err), host, password)
            }
            _ => {
                let debug = format!("{err:?}");
                let kind = debug
                    .split(|c: char| !c.is_ascii_alphanumeric())
                    .next()
                    .unwrap_or_default();
                format!("a `{kind}` error (its text is not shown)")
            }
        }
    }

    #[test]
    fn location_of_host_names() {
        for (host, expected) in [
            ("abc123.us-east-1.aws.clickhouse.cloud", "aws/us-east-1"),
            (
                "abc123.europe-west4.gcp.clickhouse.cloud",
                "gcp/europe-west4",
            ),
            ("abc123.eastus2.azure.clickhouse.cloud", "azure/eastus2"),
            ("ABC123.US-EAST-1.AWS.ClickHouse.Cloud.", "aws/us-east-1"),
            // Private endpoints (AWS PrivateLink, GCP Private Service Connect,
            // Azure Private Link) are not in the `<id>.<region>.<provider>` form.
            ("abc123.us-east-1.vpce.aws.clickhouse.cloud", "unknown"),
            ("abc123.us-east1.p.gcp.clickhouse.cloud", "unknown"),
            (
                "abc123.eastus2.privatelink.azure.clickhouse.cloud",
                "unknown",
            ),
            (".us-east-1.aws.clickhouse.cloud", "unknown"),
            ("abc123..aws.clickhouse.cloud", "unknown"),
            ("abc123.us-east-1..clickhouse.cloud", "unknown"),
            ("abc123.clickhouse.cloud", "unknown"),
            (
                "abc123.us-east-1.aws.clickhouse.cloud.example.com",
                "unknown",
            ),
            ("abc123.us-east-1.aws.example.cloud", "unknown"),
            ("abc123.us-east-1.aws.clickhouse.com", "unknown"),
            ("localhost", "unknown"),
            ("10.1.2.3", "unknown"),
            ("::1", "unknown"),
            ("", "unknown"),
        ] {
            assert_eq!(cloud_location(host), expected, "{host}");
        }
    }

    #[test]
    fn redaction() {
        let text = r#"name "abc123.us-east-1.aws.clickhouse.cloud"; Secret1., SECRET1."#;
        assert_eq!(
            redacted(text, "ABC123.us-east-1.AWS.clickhouse.cloud.", "Secret1."),
            r#"name "<host>"; <password>, SECRET1."#,
        );
        assert_eq!(redacted("...", "", "..."), "<password>");
        assert_eq!(
            redacted("pw-Host.example", "host.example", "pw-Host.example"),
            "<password>"
        );
        assert_eq!(redacted("abc", "", ""), "abc");
        assert_eq!(
            redacted(
                r#"not valid for name "<host>"; only valid for DnsName("*.us-east-1.aws.clickhouse.cloud"), 10.1.2.3:8443."#,
                "",
                "",
            ),
            r#"not valid for name "<host>"; only valid for DnsName("<name>"), <name>:8443."#,
        );
        assert_eq!(
            redacted("client error (Connect): connection refused...", "", ""),
            "client error (Connect): connection refused...",
        );
    }

    #[test]
    fn text_of_query_errors() {
        let host = "abc123.us-east-1.aws.clickhouse.cloud";
        let network = Error::Network(Box::new(std::io::Error::other(
            r#"invalid peer certificate: certificate not valid for name "abc123.us-east-1.aws.clickhouse.cloud"; certificate is only valid for DnsName("*.example.net")"#,
        )));
        assert_eq!(
            error_text(&network, host, "Secret1"),
            r#"network error: invalid peer certificate: certificate not valid for name "<host>"; certificate is only valid for DnsName("<name>")"#,
        );
        assert_eq!(
            error_text(&Error::TimedOut, host, "Secret1"),
            "timeout expired"
        );

        // Text that the server sent: an exception, a header, a type name, row data.
        for (err, kind) in [
            (
                Error::BadResponse(
                    "Code: 516. DB::Exception: alice: Authentication failed".to_owned(),
                ),
                "BadResponse",
            ),
            (
                Error::Other("the server sent the result in the `alice` format".into()),
                "Other",
            ),
            (
                Error::SchemaMismatch("column alice: type String".to_owned()),
                "SchemaMismatch",
            ),
            (Error::Custom("invalid value: alice".to_owned()), "Custom"),
            (
                Error::DataFormat(Box::new(std::io::Error::other("alice"))),
                "DataFormat",
            ),
            (
                Error::Decompression("unknown `Content-Encoding`: \"alice\"".into()),
                "Decompression",
            ),
            (Error::Compression("alice".into()), "Compression"),
            (
                Error::InvalidColumnsHeader("type alice".into()),
                "InvalidColumnsHeader",
            ),
            (Error::Unsupported("alice".to_owned()), "Unsupported"),
        ] {
            let text = error_text(&err, host, "Secret1");
            assert_eq!(text, format!("a `{kind}` error (its text is not shown)"));
        }
    }

    #[test]
    fn code_of_error_responses() {
        for (response, code) in [
            (
                "Code: 516. DB::Exception: alice: Authentication failed. \
                 (AUTHENTICATION_FAILED) (version 25.8.1.1 (official build))",
                "516",
            ),
            (
                "Code: 194. DB::Exception: user abc.example.net: password is incorrect",
                "194",
            ),
            ("no route for alice at edge-7.internal.example", "unknown"),
            (
                "Moved to https://alice:pw@other.example.net/next",
                "unknown",
            ),
            ("the end of the text: Code: ", "unknown"),
            ("", "unknown"),
        ] {
            assert_eq!(response_code(response), code, "{response}");
        }
    }

    /// Tests of the TLS handshake of the rustls connector. The `test-cloud` CI
    /// job runs the tests of this module (filter `handshake::`) with aws-lc-rs
    /// in its step "TLS handshake", which accepts only handshakes with a hybrid
    /// group, and the tests that need no server with the other TLS features
    /// (`ring`, the native root certificates, both providers, and both root
    /// stores) in its step "TLS handshake (other TLS features)".
    ///
    /// `cloud_tls13_key_exchange_group` runs only with
    /// `CLICKHOUSE_TEST_ENVIRONMENT=cloud`. It sends a query through the TLS
    /// connector of `default()` and records the TLS version, the key exchange
    /// group and the kind of handshake of each connection. The query must use
    /// exactly one connection. An error response of the server to the query
    /// (for example, an authentication error) does not fail the test: the
    /// server sends it after a complete handshake. The test requires TLS 1.3
    /// and, with a crypto provider that offers a hybrid post-quantum group by
    /// default (aws-lc-rs), a hybrid group of the default offer, such as
    /// `X25519MLKEM768`: a Cloud endpoint that selects a classical group fails
    /// the test (`strict=1` in its log line). With a provider without hybrid
    /// support (`ring`, `strict=0`), the handshake must use a classical group
    /// that a server can select from the default offer: a group of a key
    /// share, or, after a `HelloRetryRequest`, a supported group.
    ///
    /// The group of one handshake cannot show the offer of the client, so
    /// `client_hello_of_client_default` (no server) checks the fixed table of
    /// `backend()` against the default offer of the provider, and compares the
    /// TLS versions, the supported groups, the key share groups, the cipher
    /// suites and the signature schemes of the first `ClientHello` of
    /// `Client::default()` (sent to a local listener) with the ones of a
    /// rustls client with the default settings of the provider, and then the
    /// whole `ClientHello` (also the server name, ALPN and the other
    /// extensions), random values aside. It requires `X25519` (the classical
    /// fallback) in the offer, and a key share for `X25519MLKEM768` when the
    /// provider has hybrid support. For one query, `Client::default()` must
    /// make exactly one connection to a local listener that ends the handshake
    /// after the `ClientHello` in each way of `STOPS` (a close, four fatal
    /// alerts, a reset, a stall, an HTTP answer): a client that tries again
    /// after a TLS error (with other settings, or with no TLS) fails. The
    /// client of the Cloud test must send the same `ClientHello` as
    /// `Client::default()`, random values aside. With the native root
    /// certificates, `client_default_completes_each_handshake` also makes full
    /// handshakes and queries with local HTTPS servers, one for each group of
    /// the default offer. The setting of rustls for the
    /// whole process is its default crypto provider. It does not change a
    /// configuration with an explicit provider (`default_connector()` and this
    /// test give the provider). In two new processes of the test binary,
    /// `process_default_in_new_process` checks that `Client::default()` does
    /// not set that default, and does not follow a default that the
    /// application sets before or after its first `Client::default()`.
    ///
    /// There are no such tests for `native-tls`: `hyper-tls` does not give the
    /// negotiated group. The `test-cloud` CI job uses `rustls-tls`.
    #[cfg(not(feature = "native-tls"))]
    #[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
    mod handshake {
        use super::{cloud_location, error_text, response_code};
        use crate::http_client::{build_http_client, default_connector};
        use hyper::Uri;
        use hyper_rustls::{HttpsConnector, MaybeHttpsStream};
        use hyper_util::client::legacy::connect::HttpConnector;
        use rustls::{
            AlertDescription, CipherSuite, ClientConfig, ClientConnection, DigitallySignedStruct,
            HandshakeKind, NamedGroup, ProtocolVersion, RootCertStore, ServerConfig,
            ServerConnection, SignatureAlgorithm, SignatureScheme, SupportedProtocolVersion,
            client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
            crypto::{ActiveKeyExchange, CryptoProvider, SupportedKxGroup},
            pki_types::{CertificateDer, ServerName, UnixTime},
            sign::{CertifiedKey, Signer, SigningKey, SingleCertAndKey},
        };
        use std::{
            env::VarError,
            future::Future,
            net::SocketAddr,
            pin::{Pin, pin},
            sync::{
                Arc, Mutex,
                atomic::{AtomicUsize, Ordering},
            },
            task::{Context, Poll},
            time::Duration,
        };
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::{TcpListener, TcpStream},
            sync::oneshot,
        };
        use tower_service::Service;

        type Handshake = (
            Option<ProtocolVersion>,
            Option<NamedGroup>,
            Option<HandshakeKind>,
        );

        /// A Cloud service can need some time to wake up.
        const QUERY_TIMEOUT: Duration = Duration::from_secs(120);

        /// The time for a query to a local listener, with the connections that
        /// come after the query.
        const LOCAL_TIMEOUT: Duration = Duration::from_secs(10);

        /// The time that the tests wait, after a query, for a connection that
        /// starts after the query ends.
        const LATE_CONNECTIONS: Duration = Duration::from_millis(500);

        /// The time that the local listener waits, after the late connections,
        /// for the `ClientHello` of the connections that have not sent it.
        const HELLO_DEADLINE: Duration = Duration::from_secs(1);

        /// The code points of the hybrid post-quantum groups: X25519MLKEM768,
        /// SecP256r1MLKEM768 and SecP384r1MLKEM1024. Code points, not
        /// `NamedGroup` values: rustls 0.23.48 has no name for SecP384r1MLKEM1024.
        const HYBRID_GROUPS: [u16; 3] = [0x11ec, 0x11eb, 0x11ed];

        /// The classical groups (no post-quantum part).
        const CLASSICAL_GROUPS: [NamedGroup; 10] = [
            NamedGroup::X25519,
            NamedGroup::X448,
            NamedGroup::secp256r1,
            NamedGroup::secp384r1,
            NamedGroup::secp521r1,
            NamedGroup::FFDHE2048,
            NamedGroup::FFDHE3072,
            NamedGroup::FFDHE4096,
            NamedGroup::FFDHE6144,
            NamedGroup::FFDHE8192,
        ];

        /// Wraps the connector, counts the connection attempts, and records the
        /// TLS parameters of each connection.
        #[derive(Clone)]
        struct RecordHandshakes {
            inner: HttpsConnector<HttpConnector>,
            attempts: Arc<AtomicUsize>,
            handshakes: Arc<Mutex<Vec<Handshake>>>,
        }

        impl Service<Uri> for RecordHandshakes {
            type Response = <HttpsConnector<HttpConnector> as Service<Uri>>::Response;
            type Error = <HttpsConnector<HttpConnector> as Service<Uri>>::Error;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                self.inner.poll_ready(cx)
            }

            fn call(&mut self, uri: Uri) -> Self::Future {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                let connecting = self.inner.call(uri);
                let handshakes = Arc::clone(&self.handshakes);
                Box::pin(async move {
                    let stream = connecting.await?;
                    let handshake = match &stream {
                        MaybeHttpsStream::Https(tls) => {
                            let (_, conn) = tls.inner().get_ref();
                            let group = conn.negotiated_key_exchange_group().map(|g| g.name());
                            (conn.protocol_version(), group, conn.handshake_kind())
                        }
                        MaybeHttpsStream::Http(_) => (None, None, None),
                    };
                    handshakes.lock().unwrap().push(handshake);
                    Ok(stream)
                })
            }
        }

        /// The crypto provider that `default_connector()` selects (with the
        /// same `cfg`): its name, whether it offers a hybrid post-quantum
        /// group such as `X25519MLKEM768` by default, and the provider with
        /// its default settings.
        ///
        /// The second value is a fixed table, which `client_hello_of_client_default`
        /// checks against the default offer of the provider. Its rows hold for
        /// each rustls release that `Cargo.toml` allows (0.23.48 and later
        /// 0.23 releases). When a rustls release changes the default groups of
        /// a provider, the test fails: update the row, and set the rustls
        /// version in `Cargo.toml` to that release, so that the row holds for
        /// each build.
        #[cfg(feature = "rustls-tls-aws-lc")]
        fn backend() -> (&'static str, bool, CryptoProvider) {
            (
                "aws-lc-rs",
                true,
                rustls::crypto::aws_lc_rs::default_provider(),
            )
        }

        #[allow(deprecated)]
        #[cfg(all(feature = "rustls-tls-ring", not(feature = "rustls-tls-aws-lc")))]
        fn backend() -> (&'static str, bool, CryptoProvider) {
            ("ring", false, rustls::crypto::ring::default_provider())
        }

        /// Whether a group is a hybrid post-quantum group (`true`) or a
        /// classical group (`false`). A group that this test does not know
        /// fails the test: it is not a "no" of the table of `backend()`.
        fn is_hybrid(group: NamedGroup, provider_name: &str) -> bool {
            if HYBRID_GROUPS.contains(&u16::from(group)) {
                return true;
            }
            assert!(
                CLASSICAL_GROUPS.contains(&group),
                "{group:?} (of the {provider_name} provider) is not a hybrid or a classical group \
                 of this test: update the groups of this test and the table of backend()"
            );
            false
        }

        /// What a `ClientHello` offers.
        #[derive(Clone, Debug, PartialEq)]
        struct Offer {
            versions: Vec<ProtocolVersion>,
            groups: Vec<NamedGroup>,
            key_shares: Vec<NamedGroup>,
            cipher_suites: Vec<CipherSuite>,
            signature_schemes: Vec<SignatureScheme>,
        }

        /// The `ClientHello` message at the start of the TLS records of a
        /// client (a message can span records). `None` if the records hold no
        /// `ClientHello`, or not all of it.
        fn client_hello(mut records: &[u8]) -> Option<Vec<u8>> {
            let mut message = Vec::new();
            loop {
                let header = records.get(..5)?;
                // A handshake record (22).
                if header[0] != 22 {
                    return None;
                }
                let len = usize::from(u16::from_be_bytes([header[3], header[4]]));
                message.extend_from_slice(records.get(5..5 + len)?);
                records = &records[5 + len..];
                // A `ClientHello` (1) and its length of 3 bytes.
                match message.as_slice() {
                    [1, a, b, c, ..] => {
                        let len = usize::from(*a) << 16 | usize::from(*b) << 8 | usize::from(*c);
                        if message.len() >= 4 + len {
                            message.truncate(4 + len);
                            return Some(message);
                        }
                    }
                    [] | [1] | [1, _] | [1, _, _] => {}
                    _ => return None,
                }
            }
        }

        /// What a `ClientHello` message offers.
        fn offer(hello: &[u8]) -> Option<Offer> {
            fn take<'a>(input: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
                let (head, tail) = (input.get(..len)?, input.get(len..)?);
                *input = tail;
                Some(head)
            }
            fn byte(input: &mut &[u8]) -> Option<u8> {
                Some(take(input, 1)?[0])
            }
            fn number(input: &mut &[u8]) -> Option<u16> {
                let bytes = take(input, 2)?;
                Some(u16::from_be_bytes([bytes[0], bytes[1]]))
            }
            fn vector<'a>(input: &mut &'a [u8], len: Option<u16>) -> Option<&'a [u8]> {
                take(input, usize::from(len?))
            }

            let mut input = hello;
            take(&mut input, 4)?; // the type and the length of the message
            take(&mut input, 2 + 32)?; // the legacy version and the random
            let len = byte(&mut input).map(u16::from);
            vector(&mut input, len)?; // the session ID
            let len = number(&mut input);
            let mut suites = vector(&mut input, len)?;
            let len = byte(&mut input).map(u16::from);
            vector(&mut input, len)?; // the compression methods
            let len = number(&mut input);
            let mut extensions = vector(&mut input, len)?;

            let mut offer = Offer {
                versions: Vec::new(),
                groups: Vec::new(),
                key_shares: Vec::new(),
                cipher_suites: Vec::new(),
                signature_schemes: Vec::new(),
            };
            while !suites.is_empty() {
                offer
                    .cipher_suites
                    .push(CipherSuite::from(number(&mut suites)?));
            }
            while !extensions.is_empty() {
                let kind = number(&mut extensions)?;
                let len = number(&mut extensions);
                let mut data = vector(&mut extensions, len)?;
                match kind {
                    // signature_algorithms
                    13 => {
                        let len = number(&mut data);
                        let mut list = vector(&mut data, len)?;
                        while !list.is_empty() {
                            offer
                                .signature_schemes
                                .push(SignatureScheme::from(number(&mut list)?));
                        }
                    }
                    // supported_groups
                    10 => {
                        let len = number(&mut data);
                        let mut list = vector(&mut data, len)?;
                        while !list.is_empty() {
                            offer.groups.push(NamedGroup::from(number(&mut list)?));
                        }
                    }
                    // supported_versions
                    43 => {
                        let len = byte(&mut data).map(u16::from);
                        let mut list = vector(&mut data, len)?;
                        while !list.is_empty() {
                            offer
                                .versions
                                .push(ProtocolVersion::from(number(&mut list)?));
                        }
                    }
                    // key_share
                    51 => {
                        let len = number(&mut data);
                        let mut list = vector(&mut data, len)?;
                        while !list.is_empty() {
                            let group = number(&mut list)?;
                            let len = number(&mut list);
                            vector(&mut list, len)?;
                            offer.key_shares.push(NamedGroup::from(group));
                        }
                    }
                    _ => {}
                }
            }
            Some(offer)
        }

        /// The parts of a `ClientHello` message, with its random values set to
        /// zero (the random, the session ID, the keys of the key shares), and
        /// its extensions sorted (rustls sends them in a random order). Two
        /// clients with the same TLS settings send the same shape to a server
        /// name.
        type Shape = (Vec<u8>, Vec<(usize, Vec<u8>)>);

        fn shape(hello: &[u8]) -> Option<Shape> {
            let number = |bytes: &[u8], at: usize| -> Option<usize> {
                let bytes = bytes.get(at..at + 2)?;
                Some(usize::from(u16::from_be_bytes([bytes[0], bytes[1]])))
            };
            let mut head = hello.to_vec();
            let mut at = 4 + 2; // the type, the length and the legacy version
            head.get_mut(at..at + 32)?.fill(0); // the random
            at += 32;
            let len = usize::from(*hello.get(at)?);
            head.get_mut(at + 1..at + 1 + len)?.fill(0); // the session ID
            at += 1 + len;
            at += 2 + number(hello, at)?; // the cipher suites
            at += 1 + usize::from(*hello.get(at)?); // the compression methods
            let end = at + 2 + number(hello, at)?;
            at += 2;
            head.truncate(at);

            let mut extensions = Vec::new();
            while at < end {
                let (kind, len) = (number(hello, at)?, number(hello, at + 2)?);
                at += 4;
                let mut data = hello.get(at..at + len)?.to_vec();
                // key_share: a list of a group, the length of a key, a key.
                if kind == 51 {
                    let mut share = 2;
                    while share < len {
                        let key_len = number(&data, share + 2)?;
                        data.get_mut(share + 4..share + 4 + key_len)?.fill(0);
                        share += 4 + key_len;
                    }
                }
                extensions.push((kind, data));
                at += len;
            }
            extensions.sort();
            (at == end && end == hello.len()).then_some((head, extensions))
        }

        /// A rustls client configuration with the default settings of the provider.
        fn default_config(provider: CryptoProvider) -> Option<ClientConfig> {
            Some(
                ClientConfig::builder_with_provider(Arc::new(provider))
                    .with_safe_default_protocol_versions()
                    .ok()?
                    .with_root_certificates(RootCertStore::empty())
                    .with_no_client_auth(),
            )
        }

        /// The TLS records that a rustls client sends first.
        fn first_flight(config: ClientConfig, name: &str) -> Option<Vec<u8>> {
            let name = ServerName::try_from(name.to_owned()).ok()?;
            let mut conn = ClientConnection::new(Arc::new(config), name).ok()?;
            let mut records = Vec::new();
            while conn.wants_write() {
                conn.write_tls(&mut records).ok()?;
            }
            Some(records)
        }

        /// A client like `Client::default()`, with the connector of `default()`
        /// in `RecordHandshakes`.
        fn recording_client(
            attempts: &Arc<AtomicUsize>,
            handshakes: &Arc<Mutex<Vec<Handshake>>>,
        ) -> crate::Client {
            let connector = RecordHandshakes {
                inner: default_connector(),
                attempts: Arc::clone(attempts),
                handshakes: Arc::clone(handshakes),
            };
            crate::Client::with_http_client(build_http_client(connector))
        }

        /// How the local listener ends a connection after its `ClientHello`.
        #[derive(Clone, Copy, Debug)]
        enum Stop {
            /// It closes the connection.
            Close,
            /// It sends this fatal alert, then closes the connection.
            Alert(AlertDescription),
            /// It resets the connection (a TCP reset).
            Reset,
            /// It sends nothing, and keeps the connection open until the end.
            Stall,
            /// It answers with an HTTP response (not TLS), then closes the
            /// connection.
            Http,
        }

        /// Each way in which the local listener ends a connection, as a server
        /// or a middlebox can end a handshake. A client that tries again after
        /// one of them makes more than one connection.
        const STOPS: [Stop; 8] = [
            Stop::Close,
            Stop::Alert(AlertDescription::HandshakeFailure),
            Stop::Alert(AlertDescription::InternalError),
            Stop::Alert(AlertDescription::ProtocolVersion),
            Stop::Alert(AlertDescription::IllegalParameter),
            Stop::Reset,
            Stop::Stall,
            Stop::Http,
        ];

        /// The answer of the local listener with `Stop::Http`.
        const HTTP_ANSWER: &[u8] =
            b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

        /// The time that a query to the local listener with `Stop::Stall` can
        /// take: the listener never answers, and the client has no timeout for
        /// a TLS handshake, so the test ends the query.
        /// A client that connects again in less than this time (for example
        /// after a shorter handshake timeout) makes a second connection, which
        /// the test counts.
        const STALLED_QUERY: Duration = Duration::from_secs(6);

        /// The `ClientHello` message at the start of a connection, or `None`
        /// if the connection sends no `ClientHello` (a connection with no TLS,
        /// or one that ends before). Then the connection ends as `stop` says:
        /// with `Stop::Stall`, the connection is the second value.
        async fn read_client_hello(
            mut tcp: TcpStream,
            stop: Stop,
        ) -> (Option<Vec<u8>>, Option<TcpStream>) {
            let mut records = Vec::new();
            let mut buffer = [0; 4096];
            let hello = loop {
                if let Some(hello) = client_hello(&records) {
                    break Some(hello);
                }
                // Not a handshake record (22): for example a request with no TLS.
                if records.first().is_some_and(|kind| *kind != 22) {
                    break None;
                }
                match tcp.read(&mut buffer).await {
                    Ok(len) if len > 0 => records.extend_from_slice(&buffer[..len]),
                    _ => break None,
                }
            };
            match stop {
                Stop::Close => {}
                Stop::Alert(description) => {
                    // An alert record (21) of TLS 1.2 (3, 3), fatal (2).
                    let alert = [21, 3, 3, 0, 2, 2, u8::from(description)];
                    let _ = tcp.write_all(&alert).await;
                    let _ = tcp.shutdown().await;
                }
                Stop::Reset => {
                    let _ = tcp.set_zero_linger();
                }
                Stop::Stall => return (hello, Some(tcp)),
                Stop::Http => {
                    let _ = tcp.write_all(HTTP_ANSWER).await;
                    let _ = tcp.shutdown().await;
                }
            }
            (hello, None)
        }

        /// The connections that a client makes for one query to a local
        /// listener with the server name `localhost`: the `ClientHello`
        /// message of each connection, or `None` for a connection that sends
        /// none. The listener ends each connection after its `ClientHello` as
        /// `stop` says, so the query fails.
        async fn local_client_hellos(client: crate::Client, stop: Stop) -> Vec<Option<Vec<u8>>> {
            local_connections(stop, |address| async move {
                let client = client.with_url(format!("https://localhost:{}", address.port()));
                let query = client.query("SELECT 1").fetch_one::<u8>();
                if let Stop::Stall = stop {
                    let _ = tokio::time::timeout(STALLED_QUERY, query).await;
                } else {
                    // The query ends with the error of the handshake, also
                    // when the client tries again after a pause.
                    assert!(
                        query.await.is_err(),
                        "a query to a local listener that ends the handshake with {stop:?} did \
                         not fail"
                    );
                }
                // The client stays alive until the late connections are counted.
                client
            })
            .await
        }

        /// The connections that `connect` makes to a local listener, in the
        /// order in which the listener accepts them: the `ClientHello` message
        /// of each connection, or `None` for a connection that sends none. The
        /// listener ends each connection after its `ClientHello` as `stop`
        /// says. When `connect` ends, the test makes one more connection (a
        /// marker), and the listener accepts all connections before the marker
        /// (the queue of a listener is in order), and then the connections
        /// that come in `LATE_CONNECTIONS`. The value of `connect` (for example
        /// the client) stays alive until the end.
        async fn local_connections<T, F: Future<Output = T>>(
            stop: Stop,
            connect: impl FnOnce(SocketAddr) -> F,
        ) -> Vec<Option<Vec<u8>>> {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("cannot listen on a local port");
            let address = listener.local_addr().unwrap();
            let connections = async {
                let mut query = pin!(connect(address));
                let mut readers = Vec::new();
                let mut marker = None;
                let mut kept = None;
                loop {
                    tokio::select! {
                        value = &mut query, if marker.is_none() => {
                            kept = Some(value);
                            let tcp = TcpStream::connect(address)
                                .await
                                .expect("cannot connect to the local listener");
                            marker = Some((tcp.local_addr().unwrap(), tcp));
                        }
                        accepted = listener.accept() => {
                            let (tcp, peer) = accepted.expect("the local listener failed");
                            if marker.as_ref().is_some_and(|(marker, _)| *marker == peer) {
                                break;
                            }
                            readers.push(tokio::spawn(read_client_hello(tcp, stop)));
                        }
                    }
                }
                // A connection that starts after the query ends (for example a
                // request in the background) counts too.
                while let Ok(accepted) =
                    tokio::time::timeout(LATE_CONNECTIONS, listener.accept()).await
                {
                    let (tcp, _) = accepted.expect("the local listener failed");
                    readers.push(tokio::spawn(read_client_hello(tcp, stop)));
                }
                // A connection that sends nothing, and stays open, counts too.
                let deadline = tokio::time::Instant::now() + HELLO_DEADLINE;
                let mut hellos = Vec::new();
                // The connections of `Stop::Stall` stay open until the end.
                let mut stalled = Vec::new();
                for mut reader in readers {
                    match tokio::time::timeout_at(deadline, &mut reader).await {
                        Ok(read) => {
                            let (hello, tcp) = read.unwrap();
                            hellos.push(hello);
                            stalled.extend(tcp);
                        }
                        Err(_) => {
                            reader.abort();
                            hellos.push(None);
                        }
                    }
                }
                drop(kept);
                drop(stalled);
                hellos
            };
            tokio::time::timeout(LOCAL_TIMEOUT, connections)
                .await
                .unwrap_or_else(|_| {
                    panic!("a query to a local listener did not end in {LOCAL_TIMEOUT:?}")
                })
        }

        /// The `ClientHello` message of a client for a query to a local
        /// listener that closes the connection after it. The client must make
        /// exactly one connection.
        async fn local_client_hello(client: crate::Client, name: &str) -> Vec<u8> {
            let hellos = local_client_hellos(client, Stop::Close).await;
            assert_eq!(
                hellos.len(),
                1,
                "{name} made {} connections for one query to a local listener, not 1",
                hellos.len()
            );
            let hello = hellos.into_iter().next().flatten();
            hello.unwrap_or_else(|| panic!("{name} sent no ClientHello to a local listener"))
        }

        /// The offer of a rustls client with the default settings of the
        /// provider. Each of its groups must be a hybrid or a classical group
        /// of this test.
        fn default_offer(provider_name: &str, provider: CryptoProvider) -> Offer {
            let offer = default_config(provider)
                .and_then(|config| first_flight(config, "localhost"))
                .and_then(|records| client_hello(&records))
                .and_then(|hello| offer(&hello))
                .expect("cannot read the ClientHello of a default rustls client");
            assert!(
                !offer.key_shares.is_empty()
                    && offer
                        .key_shares
                        .iter()
                        .all(|group| offer.groups.contains(group))
                    && !offer.cipher_suites.is_empty()
                    && !offer.signature_schemes.is_empty(),
                "a default rustls client offers {offer:?}"
            );
            for group in &offer.groups {
                is_hybrid(*group, provider_name);
            }
            offer
        }

        /// The shape of the `ClientHello` of a rustls client with the default
        /// settings of the provider of `backend()`, to the server name
        /// `localhost`.
        fn bare_shape(provider_name: &str) -> Option<Shape> {
            let hello = default_config(backend().2)
                .and_then(|config| first_flight(config, "localhost"))
                .and_then(|records| client_hello(&records))
                .unwrap_or_else(|| {
                    panic!(
                        "cannot read the ClientHello of a default rustls client of {provider_name}"
                    )
                });
            let shape = shape(&hello);
            assert!(
                shape.is_some(),
                "cannot read the extensions of the ClientHello of a default rustls client"
            );
            shape
        }

        /// The part of the Cloud test that needs no server: the table of
        /// `backend()`, and the `ClientHello` of `Client::default()` and of the
        /// client of the Cloud test, sent to a local listener.
        #[tokio::test]
        async fn client_hello_of_client_default() {
            let (provider_name, hybrid, provider) = backend();
            let default_offer = default_offer(provider_name, provider);
            let offers_hybrid = default_offer
                .groups
                .iter()
                .any(|group| is_hybrid(*group, provider_name));
            assert_eq!(
                offers_hybrid, hybrid,
                "a default rustls client of the {provider_name} provider offers {:?}: \
                 update the table of backend() in this test",
                default_offer.groups,
            );
            // The `rustls-tls` feature selects aws-lc-rs, which has X25519MLKEM768.
            assert!(
                hybrid || !cfg!(feature = "rustls-tls"),
                "the rustls-tls feature selects the {provider_name} provider, \
                 which has no X25519MLKEM768"
            );

            let client_hello =
                local_client_hello(crate::Client::default(), "Client::default()").await;
            // A client that tries again after a TLS error (with other
            // settings, or with no TLS) makes more than one connection.
            for stop in STOPS {
                let hellos = local_client_hellos(crate::Client::default(), stop).await;
                let sent = hellos.iter().filter(|hello| hello.is_some()).count();
                assert!(
                    hellos.len() == 1 && sent == 1,
                    "Client::default() made {} connections ({sent} with a ClientHello) for one \
                     query to a local listener that ends the handshake with {stop:?}, not 1",
                    hellos.len()
                );
            }
            let client_offer =
                offer(&client_hello).expect("cannot read the ClientHello of Client::default()");
            assert_eq!(
                client_offer, default_offer,
                "Client::default() offers other TLS versions, key exchange groups, cipher \
                 suites or signature schemes than a default rustls client of the \
                 {provider_name} provider"
            );
            // The groups that a server selects: the classical fallback, and the
            // hybrid group where the provider has it by default.
            assert!(
                client_offer.groups.contains(&NamedGroup::X25519),
                "Client::default() does not offer X25519"
            );
            assert!(
                !hybrid
                    || client_offer.groups.contains(&NamedGroup::X25519MLKEM768)
                        && client_offer
                            .key_shares
                            .contains(&NamedGroup::X25519MLKEM768),
                "Client::default() sends no key share for X25519MLKEM768, which the \
                 {provider_name} provider has"
            );
            // The whole `ClientHello`, also the server name, ALPN (none for
            // HTTP/1.1 only) and the other extensions, is the one of a default
            // rustls client.
            let shape_of_default = shape(&client_hello);
            assert!(
                shape_of_default.is_some() && shape_of_default == bare_shape(provider_name),
                "Client::default() sends another ClientHello (the server name, ALPN or another \
                 extension) than a default rustls client of the {provider_name} provider"
            );

            // The Cloud test uses the client of `recording_client()`, so it must
            // send the same `ClientHello` as `Client::default()`.
            let attempts = Arc::new(AtomicUsize::new(0));
            let handshakes = Arc::new(Mutex::new(Vec::new()));
            let recording_hello = local_client_hello(
                recording_client(&attempts, &handshakes),
                "the client of the Cloud test",
            )
            .await;
            assert!(
                shape_of_default == shape(&recording_hello),
                "the client of the Cloud test sends another ClientHello than Client::default()"
            );

            // The checks of the process-wide default crypto provider of rustls
            // run in new processes of this test binary: in this process,
            // another test can set the default first.
            let path = module_path!().split_once("::").unwrap().1;
            for mode in ["none", "installed"] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .arg(format!("{path}::process_default_in_new_process"))
                    .args(["--exact", "--ignored", "--nocapture", "--test-threads=1"])
                    .env(PROCESS_DEFAULT_CHILD, mode)
                    .output()
                    .expect("cannot start this test binary again");
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    output.status.success()
                        && stdout.contains(&format!("PQ-TLS-PROCESS-DEFAULT {mode} checked")),
                    "process_default_in_new_process ({mode}) failed in a new process:\n{stdout}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }

            // The CI steps require this line: the row of the table that the
            // test checked, after all its checks.
            print_ci_line(&format!(
                "PQ-TLS-TABLE provider={provider_name} hybrid_support={} checked",
                if hybrid { "yes" } else { "no" }
            ));
        }

        /// Prints a line that a CI step reads, with a newline before it, in one
        /// write: the test harness can write the result of another test
        /// without its newline at the same time, and the text of another
        /// writer cannot come between the newline and the line.
        fn print_ci_line(line: &str) {
            let text = format!("\n{line}\n");
            print!("{text}");
        }

        /// The environment variable that turns on
        /// `process_default_in_new_process`, with its mode: `none` (the
        /// application sets its default after a first `Client::default()`) or
        /// `installed` (before its first `Client::default()`).
        const PROCESS_DEFAULT_CHILD: &str = "CLICKHOUSE_TEST_TLS_PROCESS_DEFAULT_CHILD";

        /// `client_hello_of_client_default` runs this test in new processes of
        /// this test binary, so that no other test sets the process-wide
        /// default crypto provider of rustls first. `Client::default()` must
        /// not set that default (it changes the TLS settings of the other
        /// rustls clients of the process), and it must not follow a default
        /// that the application sets: it uses the provider of its features.
        #[tokio::test]
        #[ignore = "client_hello_of_client_default runs it in a new process"]
        async fn process_default_in_new_process() {
            let Ok(mode) = std::env::var(PROCESS_DEFAULT_CHILD) else {
                eprintln!("Skipping test: client_hello_of_client_default runs it");
                return;
            };
            let (provider_name, _, provider) = backend();
            let default_offer = default_offer(provider_name, provider);
            assert!(
                CryptoProvider::get_default().is_none(),
                "the process-wide default crypto provider of rustls is set before the test"
            );
            match mode.as_str() {
                "none" => {
                    local_client_hello(crate::Client::default(), "Client::default()").await;
                    assert!(
                        CryptoProvider::get_default().is_none(),
                        "Client::default() set the process-wide default crypto provider of rustls"
                    );
                    // The application sets its default after a first
                    // `Client::default()`.
                    install_application_default(&default_offer);
                }
                // The application sets its default before its first
                // `Client::default()`.
                "installed" => install_application_default(&default_offer),
                _ => panic!("{PROCESS_DEFAULT_CHILD} must be `none` or `installed`"),
            }
            let hello = local_client_hello(crate::Client::default(), "Client::default()").await;
            let client_offer = offer(&hello);
            assert!(
                client_offer.as_ref() == Some(&default_offer),
                "Client::default() follows the process-wide default crypto provider of rustls: \
                 with a default that has only X25519, one cipher suite and one signature scheme, \
                 it offers {client_offer:?}"
            );
            println!("PQ-TLS-PROCESS-DEFAULT {mode} checked");
        }

        /// Sets the process-wide default crypto provider of rustls as an
        /// application can: the provider of the features with only X25519, one
        /// cipher suite and one signature scheme. Its offer must differ from the
        /// default offer in each of these, so that a client that follows a part
        /// of it fails. rustls does not let anything replace the default after
        /// this.
        fn install_application_default(default_offer: &Offer) {
            let mut application = backend().2;
            application
                .kx_groups
                .retain(|group| group.name() == NamedGroup::X25519);
            application
                .cipher_suites
                .retain(|suite| suite.suite() == CipherSuite::TLS13_CHACHA20_POLY1305_SHA256);
            let mapping = application.signature_verification_algorithms.mapping;
            application.signature_verification_algorithms.mapping = &mapping[..1];
            let offer = default_config(application.clone())
                .and_then(|config| first_flight(config, "localhost"))
                .and_then(|records| client_hello(&records))
                .and_then(|hello| offer(&hello))
                .expect("cannot read the ClientHello of the default of the application");
            assert!(
                offer.groups != default_offer.groups
                    && offer.cipher_suites != default_offer.cipher_suites
                    && offer.signature_schemes != default_offer.signature_schemes,
                "the default of the application offers {offer:?}, which does not differ from \
                 the default offer in its groups, cipher suites and signature schemes"
            );
            application
                .install_default()
                .expect("cannot set the process-wide default crypto provider of rustls");
        }

        #[test]
        fn client_hello_over_records() {
            let config = || default_config(backend().2).unwrap();
            let records = first_flight(config(), "localhost").unwrap();
            let hello = client_hello(&records).unwrap();
            assert_eq!(hello.len() + 5, records.len());

            let mut small = config();
            small.max_fragment_size = Some(64);
            let split = first_flight(small, "localhost").unwrap();
            let split_hello = client_hello(&split).unwrap();
            assert!(split.len() > split_hello.len() + 5, "one record only");
            assert!(client_hello(&split[..split.len() - 1]).is_none());
            assert_ne!(split_hello, hello);
            assert_eq!(shape(&split_hello), shape(&hello));
            assert!(shape(&hello).is_some());

            let offer = offer(&hello).unwrap();
            assert!(offer.versions.contains(&ProtocolVersion::TLSv1_3));
            assert!(!offer.key_shares.is_empty() && offer.groups.len() > offer.key_shares.len());
            assert!(
                offer
                    .key_shares
                    .iter()
                    .all(|group| offer.groups.contains(group))
            );
            assert!(
                offer
                    .cipher_suites
                    .contains(&CipherSuite::TLS13_AES_128_GCM_SHA256)
            );
            assert!(
                offer
                    .signature_schemes
                    .contains(&SignatureScheme::ECDSA_NISTP256_SHA256)
            );

            // The cipher suites and the signature schemes are in the offer.
            let mut provider = backend().2;
            provider.cipher_suites.reverse();
            let reversed = default_config(provider)
                .and_then(|config| first_flight(config, "localhost"))
                .and_then(|records| client_hello(&records))
                .and_then(|hello| self::offer(&hello))
                .unwrap();
            assert_eq!(reversed.groups, offer.groups);
            assert_ne!(reversed.cipher_suites, offer.cipher_suites);
            let mut provider = backend().2;
            let algorithms = provider.signature_verification_algorithms;
            provider.signature_verification_algorithms =
                rustls::crypto::WebPkiSupportedAlgorithms {
                    all: algorithms.all,
                    mapping: &algorithms.mapping[1..],
                };
            let fewer = default_config(provider)
                .and_then(|config| first_flight(config, "localhost"))
                .and_then(|records| client_hello(&records))
                .and_then(|hello| self::offer(&hello))
                .unwrap();
            assert_eq!(fewer.cipher_suites, offer.cipher_suites);
            assert_eq!(
                fewer.signature_schemes.len() + 1,
                offer.signature_schemes.len()
            );

            // Another setting gives another shape.
            let mut no_sni = config();
            no_sni.enable_sni = false;
            let no_sni = client_hello(&first_flight(no_sni, "localhost").unwrap()).unwrap();
            assert_ne!(shape(&no_sni), shape(&hello));
            let mut alpn = config();
            alpn.alpn_protocols = vec![b"http/1.1".to_vec()];
            let alpn = client_hello(&first_flight(alpn, "localhost").unwrap()).unwrap();
            assert_ne!(shape(&alpn), shape(&hello));

            // A record that is not a handshake record.
            let mut alert = records.clone();
            alert[0] = 21;
            assert!(client_hello(&alert).is_none());
        }

        /// A group of the private use range of TLS (0xFE00 to 0xFEFF), which
        /// no other part of this test names. A client with such groups at the
        /// end of its list offers them, but sends no key share for them.
        #[derive(Debug)]
        struct PrivateUseGroup(u16);

        impl SupportedKxGroup for PrivateUseGroup {
            fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, rustls::Error> {
                Err(rustls::Error::General(
                    "this test has no key exchange for this group".to_owned(),
                ))
            }

            fn name(&self) -> NamedGroup {
                NamedGroup::from(self.0)
            }
        }

        static PRIVATE_USE_GROUPS: [PrivateUseGroup; 3] = [
            PrivateUseGroup(0xfe00),
            PrivateUseGroup(0xfe01),
            PrivateUseGroup(0xfe02),
        ];

        /// `hello` (a `ClientHello` message) with a key share of 32 bytes for
        /// each group of `groups`, after its other key shares.
        fn with_key_shares(hello: &[u8], groups: &[u16]) -> Option<Vec<u8>> {
            let number = |at: usize| -> Option<usize> {
                let bytes = hello.get(at..at + 2)?;
                Some(usize::from(u16::from_be_bytes([bytes[0], bytes[1]])))
            };
            let mut shares = Vec::new();
            for group in groups {
                shares.extend(group.to_be_bytes());
                shares.extend(32u16.to_be_bytes());
                shares.extend([1; 32]);
            }
            let mut at = 4 + 2 + 32; // the type, the length, the legacy version, the random
            at += 1 + usize::from(*hello.get(at)?); // the session ID
            at += 2 + number(at)?; // the cipher suites
            at += 1 + usize::from(*hello.get(at)?); // the compression methods
            let extensions = at;
            let end = at + 2 + number(at)?;
            at += 2;
            while at < end {
                let len = number(at + 2)?;
                // key_share: the type, the length, the length of the list, the list.
                if number(at)? == 51 {
                    let mut out = hello.to_vec();
                    out.splice(at + 4 + len..at + 4 + len, shares.iter().copied());
                    // The lengths of the message (3 bytes), of the extensions, of
                    // the extension and of the list.
                    let message = u32::try_from(out.len() - 4).ok()?.to_be_bytes();
                    out[1..4].copy_from_slice(&message[1..]);
                    for at in [extensions, at + 2, at + 4] {
                        let value = u16::try_from(number(at)? + shares.len()).ok()?;
                        out[at..at + 2].copy_from_slice(&value.to_be_bytes());
                    }
                    return Some(out);
                }
                at += 4 + len;
            }
            None
        }

        /// Ends a task when it is dropped.
        struct AbortOnDrop(tokio::task::JoinHandle<()>);

        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }

        /// The local listener records the `ClientHello` of each connection,
        /// with all its groups and key shares, in the order in which it
        /// accepts the connections: a `ClientHello` with another group list
        /// than the others, sent in two parts; a connection with no TLS; a
        /// connection that sends nothing and stays open; a connection whose
        /// `ClientHello` comes after the late connections are counted (from a
        /// task of the value of `connect`); a `ClientHello` with the default
        /// settings; and one more connection, from a task of the value of
        /// `connect`, after `connect` ends. Then, for each stop mode of `STOPS`,
        /// the listener records the `ClientHello`, sends nothing before it, and
        /// ends the connection as the mode says.
        #[tokio::test]
        async fn local_listener_records_each_connection() {
            let (provider_name, hybrid, provider) = backend();
            // The groups of the provider in reverse order, and after them the
            // groups that no other part of this test names.
            let mut other = provider.clone();
            other.kx_groups.reverse();
            other.kx_groups.extend(
                PRIVATE_USE_GROUPS
                    .iter()
                    .map(|g| g as &dyn SupportedKxGroup),
            );
            // The `ClientHello` message of a rustls client with the default
            // settings of a provider: its first flight is one TLS record.
            let hello_of = |provider: &CryptoProvider| -> Vec<u8> {
                let records = default_config(provider.clone())
                    .and_then(|config| first_flight(config, "localhost"))
                    .expect("cannot make the first TLS records of a rustls client");
                assert_eq!(
                    usize::from(u16::from_be_bytes([records[3], records[4]])) + 5,
                    records.len(),
                    "the first flight of a rustls client is not one TLS record"
                );
                records[5..].to_vec()
            };
            let record_of = |hello: &[u8]| -> Vec<u8> {
                let mut record = vec![22, 3, 1];
                record.extend(u16::try_from(hello.len()).unwrap().to_be_bytes());
                record.extend(hello);
                record
            };
            // rustls sends at most two key shares, so the test adds key shares
            // for the groups of the private use range.
            let added = PRIVATE_USE_GROUPS
                .iter()
                .map(|group| group.0)
                .collect::<Vec<_>>();
            let unedited = hello_of(&other);
            let edited =
                with_key_shares(&unedited, &added).expect("cannot add key shares to a ClientHello");
            let mut acceptor = rustls::server::Acceptor::default();
            acceptor
                .read_tls(&mut &record_of(&edited)[..])
                .expect("rustls cannot read the record with the added key shares");
            assert!(
                acceptor.accept().is_ok_and(|accepted| accepted.is_some()),
                "rustls cannot read the ClientHello with the added key shares"
            );
            let hellos = [
                edited,
                hello_of(&provider),
                hello_of(&provider),
                hello_of(&provider),
            ];
            let groups = |provider: &CryptoProvider| {
                provider
                    .kx_groups
                    .iter()
                    .map(|group| group.name())
                    .collect::<Vec<_>>()
            };
            let expected_groups = [
                groups(&other),
                groups(&provider),
                groups(&provider),
                groups(&provider),
            ];

            let answers = Arc::new(Mutex::new(Vec::new()));
            let recorded = local_connections(Stop::Close, |address| {
                let records = hellos.iter().map(|h| record_of(h)).collect::<Vec<_>>();
                let answers = Arc::clone(&answers);
                async move {
                    let connect = move || async move {
                        TcpStream::connect(address)
                            .await
                            .expect("cannot connect to the local listener")
                    };
                    // The listener closes a connection after its `ClientHello`,
                    // or when the first byte of the connection is not the
                    // start of a TLS handshake record.
                    // With `Stop::Close`, it sends nothing.
                    let pause = Duration::from_millis(50);
                    let send = move |mut tcp: TcpStream, parts: Vec<Vec<u8>>| {
                        let answers = Arc::clone(&answers);
                        async move {
                            for part in parts {
                                tcp.write_all(&part)
                                    .await
                                    .expect("cannot send to the local listener");
                                tokio::time::sleep(pause).await;
                            }
                            let mut answer = Vec::new();
                            let _ = tcp.read_to_end(&mut answer).await;
                            answers.lock().unwrap().push(answer);
                        }
                    };
                    let [first, delayed, second, late] = records.try_into().unwrap();
                    send(
                        connect().await,
                        vec![first[..10].to_vec(), first[10..].to_vec()],
                    )
                    .await;
                    send(
                        connect().await,
                        vec![b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".to_vec()],
                    )
                    .await;
                    let silent = connect().await;
                    // Its `ClientHello` comes after the window for the late
                    // connections (`LATE_CONNECTIONS` after the late connection
                    // below, which starts `pause` and `late_delay` after this
                    // task), in the middle of `HELLO_DEADLINE`.
                    let late_delay = Duration::from_millis(100);
                    let delayed_tcp = connect().await;
                    let send_delayed = send.clone();
                    let delayed = tokio::spawn(async move {
                        tokio::time::sleep(
                            pause + late_delay + LATE_CONNECTIONS + HELLO_DEADLINE / 2,
                        )
                        .await;
                        send_delayed(delayed_tcp, vec![delayed]).await;
                    });
                    send(connect().await, vec![second]).await;
                    let late = tokio::spawn(async move {
                        tokio::time::sleep(late_delay).await;
                        send(connect().await, vec![late]).await;
                    });
                    (silent, [AbortOnDrop(delayed), AbortOnDrop(late)])
                }
            })
            .await;

            let expected = [
                Some(&hellos[0]),
                None,
                None,
                Some(&hellos[1]),
                Some(&hellos[2]),
                Some(&hellos[3]),
            ];
            // For each recorded entry: `None` for no ClientHello, else the
            // position of its bytes in `hellos` (`Some(None)`: none of them).
            let positions = recorded
                .iter()
                .map(|hello| hello.as_ref().map(|h| hellos.iter().position(|e| e == h)))
                .collect::<Vec<_>>();
            assert!(
                recorded.iter().map(Option::as_ref).eq(expected),
                "the local listener recorded {positions:?} (the positions of the ClientHello \
                 messages, or None), not [Some(Some(0)), None, None, Some(Some(1)), \
                 Some(Some(2)), Some(Some(3))]"
            );
            let answers = answers.lock().unwrap().clone();
            assert!(
                answers.len() == 5 && answers.iter().all(Vec::is_empty),
                "the local listener with Stop::Close sent {answers:?} to {} connections, not \
                 nothing to 5",
                answers.len()
            );
            let offers = hellos
                .iter()
                .zip(&expected_groups)
                .map(|(hello, groups)| {
                    let offer = offer(hello).expect("cannot read a ClientHello");
                    assert_eq!(
                        &offer.groups, groups,
                        "a ClientHello offers other groups than the list of its client"
                    );
                    // rustls sends a key share for the first group of the list.
                    assert_eq!(
                        offer.key_shares.first(),
                        groups.first(),
                        "the first key share of a ClientHello is not for the first group of the \
                         list of its client"
                    );
                    offer
                })
                .collect::<Vec<_>>();
            let mut expected_shares = offer(&unedited)
                .expect("cannot read a ClientHello")
                .key_shares;
            expected_shares.extend(added.iter().map(|group| NamedGroup::from(*group)));
            assert_eq!(
                offers[0].key_shares, expected_shares,
                "a ClientHello with added key shares has other key shares than its own and the \
                 added ones"
            );
            // With the default groups of a provider that has X25519MLKEM768,
            // rustls also sends a key share for a classical group (0.23.48:
            // X25519, which X25519MLKEM768 holds; 0.23.49: the first classical
            // group of the list).
            let shares = &offers[1].key_shares;
            assert!(
                !hybrid
                    || shares.len() >= 2
                        && shares[1..].iter().any(|g| !is_hybrid(*g, provider_name)),
                "a default rustls client of the {provider_name} provider sends the key shares \
                 {shares:?}, with no key share for a classical group"
            );

            // Each stop mode: the listener records the `ClientHello`, sends
            // nothing before it, and then ends the connection as its mode says.
            let mut client = ClientConnection::new(
                Arc::new(default_config(provider.clone()).unwrap()),
                ServerName::try_from("localhost").unwrap(),
            )
            .unwrap();
            let mut flight = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut flight).unwrap();
            }
            // The first flight of a rustls client is one TLS record.
            assert_eq!(
                usize::from(u16::from_be_bytes([flight[3], flight[4]])) + 5,
                flight.len()
            );
            for stop in STOPS {
                let answer = Arc::new(Mutex::new(None));
                let recorded = local_connections(stop, |address| {
                    let answer = Arc::clone(&answer);
                    let flight = flight.clone();
                    async move {
                        let mut tcp = TcpStream::connect(address)
                            .await
                            .expect("cannot connect to the local listener");
                        let early =
                            tokio::time::timeout(Duration::from_millis(100), tcp.read(&mut [0; 1]))
                                .await;
                        assert!(
                            early.is_err(),
                            "the local listener with {stop:?} answered before the ClientHello"
                        );
                        tcp.write_all(&flight)
                            .await
                            .expect("cannot send to the local listener");
                        let mut bytes = Vec::new();
                        let read = tokio::time::timeout(
                            Duration::from_millis(300),
                            tcp.read_to_end(&mut bytes),
                        )
                        .await;
                        *answer.lock().unwrap() = Some(match read {
                            Ok(Ok(_)) => Answer::Closed(bytes),
                            Ok(Err(err)) => Answer::Error(err.kind()),
                            Err(_) => Answer::Open(bytes),
                        });
                    }
                })
                .await;
                assert!(
                    recorded == [Some(flight[5..].to_vec())],
                    "the local listener with {stop:?} recorded {:?} (true: a ClientHello), not \
                     the ClientHello of its one connection",
                    recorded.iter().map(Option::is_some).collect::<Vec<_>>()
                );
                let answer = answer.lock().unwrap().take().unwrap();
                let expected = match (stop, &answer) {
                    (Stop::Close, Answer::Closed(bytes)) => bytes.is_empty(),
                    (Stop::Alert(description), Answer::Closed(bytes)) => {
                        let mut client = ClientConnection::new(
                            Arc::new(default_config(provider.clone()).unwrap()),
                            ServerName::try_from("localhost").unwrap(),
                        )
                        .unwrap();
                        client
                            .read_tls(&mut &bytes[..])
                            .expect("cannot read the answer of the local listener");
                        matches!(
                            client.process_new_packets(),
                            Err(rustls::Error::AlertReceived(received)) if received == description
                        )
                    }
                    (Stop::Reset, Answer::Error(kind)) => {
                        *kind == std::io::ErrorKind::ConnectionReset
                    }
                    (Stop::Stall, Answer::Open(bytes)) => bytes.is_empty(),
                    (Stop::Http, Answer::Closed(bytes)) => bytes == HTTP_ANSWER,
                    _ => false,
                };
                assert!(
                    expected,
                    "the local listener with {stop:?} answered a ClientHello with {answer:?}"
                );
            }
        }

        /// What a connection to the local listener gets after its `ClientHello`.
        #[derive(Debug)]
        enum Answer {
            /// These bytes, and then the end of the connection.
            Closed(Vec<u8>),
            /// An error.
            Error(std::io::ErrorKind),
            /// These bytes, and the connection stays open.
            Open(Vec<u8>),
        }

        /// A certificate check that accepts every server, for the local TLS
        /// server of `recorder_reads_each_handshake`: that test checks what
        /// `RecordHandshakes` reads from a connection, not the certificate check.
        #[derive(Debug)]
        struct AcceptAnyServer;

        impl ServerCertVerifier for AcceptAnyServer {
            fn verify_server_cert(
                &self,
                _: &CertificateDer<'_>,
                _: &[CertificateDer<'_>],
                _: &ServerName<'_>,
                _: &[u8],
                _: UnixTime,
            ) -> Result<ServerCertVerified, rustls::Error> {
                Ok(ServerCertVerified::assertion())
            }

            fn verify_tls12_signature(
                &self,
                _: &[u8],
                _: &CertificateDer<'_>,
                _: &DigitallySignedStruct,
            ) -> Result<HandshakeSignatureValid, rustls::Error> {
                Ok(HandshakeSignatureValid::assertion())
            }

            fn verify_tls13_signature(
                &self,
                _: &[u8],
                _: &CertificateDer<'_>,
                _: &DigitallySignedStruct,
            ) -> Result<HandshakeSignatureValid, rustls::Error> {
                Ok(HandshakeSignatureValid::assertion())
            }

            fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
                vec![SignatureScheme::ECDSA_NISTP256_SHA256]
            }
        }

        /// The key of the local TLS server: its signatures are zero bytes,
        /// which `AcceptAnyServer` accepts.
        #[derive(Debug)]
        struct UncheckedKey;

        impl SigningKey for UncheckedKey {
            fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
                offered
                    .contains(&SignatureScheme::ECDSA_NISTP256_SHA256)
                    .then(|| Box::new(UncheckedKey) as Box<dyn Signer>)
            }

            fn algorithm(&self) -> SignatureAlgorithm {
                SignatureAlgorithm::ECDSA
            }
        }

        impl Signer for UncheckedKey {
            fn sign(&self, _: &[u8]) -> Result<Vec<u8>, rustls::Error> {
                Ok(vec![0; 64])
            }

            fn scheme(&self) -> SignatureScheme {
                SignatureScheme::ECDSA_NISTP256_SHA256
            }
        }

        /// A local TLS server that allows only `group` and `version`. It
        /// completes the handshake of one connection, closes it, and sends the
        /// TLS version, the group and the kind of the handshake as the server
        /// saw them. The test awaits them (`server_view`), so that the tasks of
        /// the client run while the server works.
        fn local_tls_server(
            group: NamedGroup,
            version: &'static SupportedProtocolVersion,
        ) -> (SocketAddr, oneshot::Receiver<Handshake>) {
            let mut provider = backend().2;
            provider.kx_groups.retain(|kx| kx.name() == group);
            let key =
                CertifiedKey::new(vec![CertificateDer::from(vec![0])], Arc::new(UncheckedKey));
            let config = Arc::new(
                ServerConfig::builder_with_provider(Arc::new(provider))
                    .with_protocol_versions(&[version])
                    .expect("cannot make the configuration of the local TLS server")
                    .with_no_client_auth()
                    .with_cert_resolver(Arc::new(SingleCertAndKey::from(key))),
            );
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("cannot listen on a local port");
            let address = listener.local_addr().unwrap();
            let (server, view) = oneshot::channel();
            std::thread::spawn(move || {
                let (mut tcp, _) = listener.accept().expect("the local TLS server failed");
                tcp.set_read_timeout(Some(LOCAL_TIMEOUT)).unwrap();
                tcp.set_write_timeout(Some(LOCAL_TIMEOUT)).unwrap();
                let mut conn = ServerConnection::new(config).unwrap();
                while conn.is_handshaking() && conn.complete_io(&mut tcp).is_ok() {}
                let _ = conn.complete_io(&mut tcp);
                let group = conn.negotiated_key_exchange_group().map(|g| g.name());
                let _ = server.send((conn.protocol_version(), group, conn.handshake_kind()));
            });
            (address, view)
        }

        /// What a local server thread sent, or why it sent nothing: it ended
        /// with no view (it got no connection, or it failed), or it sent
        /// nothing in `LOCAL_TIMEOUT`. The test awaits it and does not block:
        /// in the runtime of the test (one thread), a task of the client (for
        /// example a request in the background) runs only while the test
        /// awaits, and a server counts the connections of such tasks too.
        async fn server_view<T>(view: oneshot::Receiver<T>) -> Result<T, String> {
            match tokio::time::timeout(LOCAL_TIMEOUT, view).await {
                Ok(Ok(view)) => Ok(view),
                Ok(Err(_)) => Err("it ended with no view (no connection, or a panic)".to_owned()),
                Err(_) => Err(format!("it sent nothing in {LOCAL_TIMEOUT:?}")),
            }
        }

        /// `RecordHandshakes` records the TLS version, the group that the server
        /// selected and the kind of each handshake. A local TLS server allows
        /// only one group: with TLS 1.3, a group of the default offer with no
        /// key share (not the first preference of the client: the server asks
        /// for it with a HelloRetryRequest), and the group of a key share; with
        /// TLS 1.2, the first of these.
        #[tokio::test]
        async fn recorder_reads_each_handshake() {
            let (provider_name, _, provider) = backend();
            let default_offer = default_offer(provider_name, provider.clone());
            let retry_group = *default_offer
                .groups
                .iter()
                .rev()
                .find(|group| !default_offer.key_shares.contains(group))
                .expect("a default rustls client sends a key share for each group that it offers");
            let share_group = *default_offer.key_shares.last().unwrap();
            let cases = [
                (
                    &rustls::version::TLS13,
                    ProtocolVersion::TLSv1_3,
                    retry_group,
                    HandshakeKind::FullWithHelloRetryRequest,
                ),
                (
                    &rustls::version::TLS13,
                    ProtocolVersion::TLSv1_3,
                    share_group,
                    HandshakeKind::Full,
                ),
                (
                    &rustls::version::TLS12,
                    ProtocolVersion::TLSv1_2,
                    retry_group,
                    HandshakeKind::Full,
                ),
            ];
            for (version, version_name, group, kind) in cases {
                let (address, server) = local_tls_server(group, version);
                let mut config = default_config(provider.clone())
                    .expect("cannot make a rustls client configuration");
                config
                    .dangerous()
                    .set_certificate_verifier(Arc::new(AcceptAnyServer));
                let mut http = HttpConnector::new();
                http.enforce_http(false);
                let attempts = Arc::new(AtomicUsize::new(0));
                let handshakes = Arc::new(Mutex::new(Vec::new()));
                let recorder = RecordHandshakes {
                    inner: hyper_rustls::HttpsConnectorBuilder::new()
                        .with_tls_config(config)
                        .https_or_http()
                        .enable_http1()
                        .wrap_connector(http),
                    attempts: Arc::clone(&attempts),
                    handshakes: Arc::clone(&handshakes),
                };
                let client = crate::Client::with_http_client(build_http_client(recorder))
                    .with_url(format!("https://localhost:{}", address.port()));
                // The server closes the connection after its handshake, so the
                // query fails.
                tokio::time::timeout(LOCAL_TIMEOUT, client.query("SELECT 1").fetch_one::<u8>())
                    .await
                    .expect("a query to the local TLS server did not end")
                    .expect_err("the local TLS server sends no response");
                // A client that does not connect leaves the server waiting.
                let server_view = server_view(server).await.unwrap_or_else(|why| {
                    panic!(
                        "the local TLS server that allows only {group:?} and {version_name:?} \
                         made no handshake: {why}"
                    )
                });
                let expected = (Some(version_name), Some(group), Some(kind));
                assert_eq!(
                    server_view, expected,
                    "the local TLS server that allows only {group:?} and {version_name:?} made \
                     another handshake"
                );
                // A connection attempt that the client starts after the query
                // ends (for example a retry in the background) counts too.
                tokio::time::sleep(LATE_CONNECTIONS).await;
                let attempts = attempts.load(Ordering::SeqCst);
                assert_eq!(
                    attempts, 1,
                    "the client made {attempts} connection attempts to the local TLS server, \
                     not 1"
                );
                assert_eq!(
                    *handshakes.lock().unwrap(),
                    [expected],
                    "RecordHandshakes recorded other TLS parameters than the handshake with a \
                     server that allows only {group:?} and {version_name:?}"
                );
            }
        }

        /// The full handshakes of `Client::default()` with local HTTPS servers,
        /// with the native root certificates only (see
        /// `client_default_completes_each_handshake`).
        #[cfg(feature = "rustls-tls-native-roots")]
        mod full_handshakes {
            use super::*;
            use rustls::{
                CertificateError,
                pki_types::{PrivateKeyDer, pem::PemObject},
            };
            use std::error::Error as StdError;

            /// A test certificate authority, and a certificate for `localhost` that
            /// it issued, with the key of that certificate (ECDSA P-256, valid until
            /// 2126). Only the tests of this module use them. The key of the
            /// authority was not kept, so no other certificate has it as issuer.
            const TEST_CA: &str = "\
-----BEGIN CERTIFICATE-----
MIIBrzCCAVWgAwIBAgIUIWF/VjJYcxJ45dnZF27f34cHYQ0wCgYIKoZIzj0EAwIw
JDEiMCAGA1UEAwwZY2xpY2tob3VzZS1ycyBUTFMgdGVzdCBDQTAgFw0yNjEyMTUx
NjE1MThaGA8yMTI2MTEyMTE2MTUxOFowJDEiMCAGA1UEAwwZY2xpY2tob3VzZS1y
cyBUTFMgdGVzdCBDQTBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABIKQEvO0CBCd
oeACgBIximckRM0jgEnGdAwlv1TiCaEQkcnFyMsRP5CVgISc9SjY+SUZWLqEgYFk
NdpZMdFycv+jYzBhMB0GA1UdDgQWBBQir4Ng5OQQbTqyn3qk6jACVNekajAfBgNV
HSMEGDAWgBQir4Ng5OQQbTqyn3qk6jACVNekajAPBgNVHRMBAf8EBTADAQH/MA4G
A1UdDwEB/wQEAwICBDAKBggqhkjOPQQDAgNIADBFAiEA/Gj/NpgzJes7lyhqSoMZ
/l/pPqnujx/MMAiuYScZYBICIDA9QqtAvFPwkiNXiiZaKky1pHm7e0cCdLL+ttQa
u4ay
-----END CERTIFICATE-----
";
            const TEST_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIByjCCAW+gAwIBAgIUfgS/9IG8Njs/5MFo5wsj5Md7P9wwCgYIKoZIzj0EAwIw
JDEiMCAGA1UEAwwZY2xpY2tob3VzZS1ycyBUTFMgdGVzdCBDQTAgFw0yNjEyMTUx
NjE1MThaGA8yMTI2MTEyMTE2MTUxOFowFDESMBAGA1UEAwwJbG9jYWxob3N0MFkw
EwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEPopLHTzXLF3k45xYB3d8kWA4Y26XR65/
z27yQKTa9sX0JE9doKwrr29lqGBPvS5OqXxvfZ+IRQIju2YVuYV62KOBjDCBiTAM
BgNVHRMBAf8EAjAAMA4GA1UdDwEB/wQEAwIHgDATBgNVHSUEDDAKBggrBgEFBQcD
ATAUBgNVHREEDTALgglsb2NhbGhvc3QwHQYDVR0OBBYEFEh0pS6/BJJ4T72GQ1Wm
UimHwFX/MB8GA1UdIwQYMBaAFCKvg2Dk5BBtOrKfeqTqMAJU16RqMAoGCCqGSM49
BAMCA0kAMEYCIQC3vX/S1XfsluSy7tVqAPZQ0NIKpiwnbXUKHLVfphL0KQIhAMt0
8W7tv8JraIHF0vT1P5pvQloieBcy2KpehV+OdFRZ
-----END CERTIFICATE-----
";
            const TEST_KEY: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgp4CAwdP3JZdPzuRu
JDEfFGEPWpgl049PHxb3MfGgkLmhRANCAAQ+iksdPNcsXeTjnFgHd3yRYDhjbpdH
rn/PbvJApNr2xfQkT12grCuvb2WoYE+9Lk6pfG99n4hFAiO7ZhW5hXrY
-----END PRIVATE KEY-----
";

            /// A self-signed certificate for `localhost`, and its key: no
            /// certificate authority issued it, so the client does not trust it.
            const UNTRUSTED_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBuTCCAV+gAwIBAgIUJyGrzRvvQ8sdLE73m1tlgp6fOS8wCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIxNTE3MDMzMVoYDzIxMjYxMTIx
MTcwMzMxWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAATGCMkSHhhbUYkzM7h84D1l8l/X8M3HjbNGiVDnedM+KOvPsN0KZE12
EwbWRgPTs2kVo8NFcG4/0T9RRolEVGO3o4GMMIGJMB0GA1UdDgQWBBSGERfdwq8w
UP7oNqd8ABLEW7pKtTAfBgNVHSMEGDAWgBSGERfdwq8wUP7oNqd8ABLEW7pKtTAM
BgNVHRMBAf8EAjAAMA4GA1UdDwEB/wQEAwIHgDATBgNVHSUEDDAKBggrBgEFBQcD
ATAUBgNVHREEDTALgglsb2NhbGhvc3QwCgYIKoZIzj0EAwIDSAAwRQIgc7bCEi56
ZxjvcKAjVSMTXsnGoG6DGzx4TorwoezX+3YCIQDwJgpRwD3H+yEhPSrFKy1YJEZc
ddO2cVQb6NigIfpCWw==
-----END CERTIFICATE-----
";
            const UNTRUSTED_KEY: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgvmXyZFAuiosHq0CU
OoTarDVJAf1jt4ysi1r51rmyR52hRANCAATGCMkSHhhbUYkzM7h84D1l8l/X8M3H
jbNGiVDnedM+KOvPsN0KZE12EwbWRgPTs2kVo8NFcG4/0T9RRolEVGO3
-----END PRIVATE KEY-----
";

            /// What a `ClientHello` message offers, with no key shares.
            fn offer_without_key_shares(hello: &[u8]) -> Option<Offer> {
                offer(hello).map(|offer| Offer {
                    key_shares: Vec::new(),
                    ..offer
                })
            }

            /// A certificate that the client must refuse: what it is, the
            /// certificate and its key, the host of the URL, and the error.
            type Refusal = (
                &'static str,
                (&'static str, &'static str),
                &'static str,
                fn(&CertificateError) -> bool,
            );

            /// What a local HTTPS server saw: the handshake, the number of
            /// requests with the query `SELECT 1`, and the number of connections.
            #[derive(Debug, PartialEq)]
            struct ServerView {
                handshake: Handshake,
                queries: usize,
                connections: usize,
            }

            /// A local HTTPS server with a certificate (`TEST_CERT` or
            /// `UNTRUSTED_CERT`) and its key, which
            /// allows only `group` and `version` and makes full handshakes only (no
            /// session tickets). It answers a request with the query `SELECT 1`
            /// with an empty `200 OK`, closes the connection, counts the
            /// connections that come in `LATE_CONNECTIONS` after that, and then
            /// sends what it saw (the test awaits it with `server_view`).
            fn local_https_server(
                group: NamedGroup,
                version: &'static SupportedProtocolVersion,
                (cert, key): (&str, &str),
            ) -> (SocketAddr, oneshot::Receiver<ServerView>) {
                let mut provider = backend().2;
                provider.kx_groups.retain(|kx| kx.name() == group);
                let cert = CertificateDer::from_pem_slice(cert.as_bytes())
                    .expect("cannot read the test certificate");
                let key = PrivateKeyDer::from_pem_slice(key.as_bytes())
                    .expect("cannot read the key of the test certificate");
                let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
                    .with_protocol_versions(&[version])
                    .expect("cannot make the configuration of the local HTTPS server")
                    .with_no_client_auth()
                    .with_single_cert(vec![cert], key)
                    .expect("cannot use the test certificate");
                config.send_tls13_tickets = 0;
                config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
                let config = Arc::new(config);
                let listener = std::net::TcpListener::bind("127.0.0.1:0")
                    .expect("cannot listen on a local port");
                listener.set_nonblocking(true).unwrap();
                let address = listener.local_addr().unwrap();
                let (server, view) = oneshot::channel();
                std::thread::spawn(move || {
                    let accept = |until: std::time::Instant| loop {
                        match listener.accept() {
                            Ok((tcp, _)) => break Some(tcp),
                            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                                if std::time::Instant::now() >= until {
                                    break None;
                                }
                                std::thread::sleep(Duration::from_millis(10));
                            }
                            Err(err) => panic!("the local HTTPS server failed: {err}"),
                        }
                    };
                    // No connection: the test gets no view.
                    let Some(tcp) = accept(std::time::Instant::now() + LOCAL_TIMEOUT) else {
                        return;
                    };
                    tcp.set_nonblocking(false).unwrap();
                    tcp.set_read_timeout(Some(LOCAL_TIMEOUT)).unwrap();
                    tcp.set_write_timeout(Some(LOCAL_TIMEOUT)).unwrap();
                    let conn = ServerConnection::new(config).unwrap();
                    let mut tls = rustls::StreamOwned::new(conn, tcp);
                    let queries = usize::from(read_query(&mut tls));
                    if queries == 1 {
                        let ok = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                        let _ = std::io::Write::write_all(&mut tls, ok);
                        tls.conn.send_close_notify();
                        let _ = std::io::Write::flush(&mut tls);
                    }
                    let conn = &tls.conn;
                    let group = conn.negotiated_key_exchange_group().map(|g| g.name());
                    let handshake = (conn.protocol_version(), group, conn.handshake_kind());
                    drop(tls);
                    let until = std::time::Instant::now() + LATE_CONNECTIONS;
                    let connections = 1 + std::iter::from_fn(|| accept(until)).count();
                    let _ = server.send(ServerView {
                        handshake,
                        queries,
                        connections,
                    });
                });
                (address, view)
            }

            /// Reads an HTTP request: whether it is a POST request with the query
            /// `SELECT 1` as its body.
            fn read_query(tls: &mut impl std::io::Read) -> bool {
                let mut request = Vec::new();
                let mut buffer = [0; 4096];
                let head = loop {
                    if let Some(at) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                    match tls.read(&mut buffer) {
                        Ok(len) if len > 0 => request.extend_from_slice(&buffer[..len]),
                        _ => return false,
                    }
                };
                let text = String::from_utf8_lossy(&request[..head]).to_ascii_lowercase();
                let Some(len) = text.lines().find_map(|line| {
                    line.strip_prefix("content-length:")
                        .and_then(|len| len.trim().parse::<usize>().ok())
                }) else {
                    return false;
                };
                while request.len() < head + len {
                    match tls.read(&mut buffer) {
                        Ok(read) if read > 0 => request.extend_from_slice(&buffer[..read]),
                        _ => return false,
                    }
                }
                text.starts_with("post ") && &request[head..] == b"SELECT 1"
            }

            /// The rustls error in the chain of `err`. An `std::io::Error` holds it
            /// as its inner error, which `source()` skips.
            fn tls_error<'a>(err: &'a (dyn StdError + 'static)) -> Option<&'a rustls::Error> {
                if let Some(tls) = err.downcast_ref::<rustls::Error>() {
                    return Some(tls);
                }
                let inner = err
                    .downcast_ref::<std::io::Error>()
                    .and_then(|io| io.get_ref())
                    .and_then(|inner| tls_error(inner));
                inner.or_else(|| err.source().and_then(tls_error))
            }

            /// The environment variable that turns on `handshakes_in_new_process`.
            const HANDSHAKES_CHILD: &str = "CLICKHOUSE_TEST_TLS_HANDSHAKES_CHILD";

            /// `Client::default()` completes a TLS handshake with each group of its
            /// offer and with TLS 1.2 and each classical group, and then sends its
            /// query. Only with the native root certificates: a new process of this
            /// test binary gets the test certificate authority in `SSL_CERT_FILE`,
            /// so that `Client::default()` trusts the local HTTPS server. The
            /// WebPKI root certificates are fixed: no local server can have a
            /// certificate that they trust.
            #[tokio::test]
            async fn client_default_completes_each_handshake() {
                let (provider_name, _, _) = backend();
                // A new file: `create_new` fails when the name exists, also as
                // a link, so the test writes no other file.
                let nanos = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos();
                let ca_file = std::env::temp_dir().join(format!(
                    "clickhouse-rs-tls-test-ca-{}-{nanos}.pem",
                    std::process::id()
                ));
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&ca_file)
                    .expect("cannot make a new file for the test certificate authority");
                std::io::Write::write_all(&mut file, TEST_CA.as_bytes())
                    .expect("cannot write the test certificate authority to a file");
                drop(file);
                let path = module_path!().split_once("::").unwrap().1;
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .arg(format!("{path}::handshakes_in_new_process"))
                    .args(["--exact", "--ignored", "--nocapture", "--test-threads=1"])
                    .env(HANDSHAKES_CHILD, "1")
                    .env("SSL_CERT_FILE", &ca_file)
                    .env_remove("SSL_CERT_DIR")
                    .output()
                    .expect("cannot start this test binary again");
                let _ = std::fs::remove_file(&ca_file);
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    output.status.success() && stdout.contains("PQ-TLS-HANDSHAKES checked"),
                    "handshakes_in_new_process failed in a new process:\n{stdout}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                // The CI step of the native root certificates requires this line.
                print_ci_line(&format!(
                    "PQ-TLS-HANDSHAKES provider={provider_name} checked"
                ));
            }

            #[tokio::test]
            #[ignore = "client_default_completes_each_handshake runs it in a new process"]
            async fn handshakes_in_new_process() {
                if std::env::var_os(HANDSHAKES_CHILD).is_none() {
                    eprintln!("Skipping test: client_default_completes_each_handshake runs it");
                    return;
                }
                let (provider_name, _, provider) = backend();
                let default_offer = default_offer(provider_name, provider);
                let mut cases = Vec::new();
                for group in &default_offer.groups {
                    // A group with no key share: the server asks for it with a
                    // HelloRetryRequest.
                    let kind = if default_offer.key_shares.contains(group) {
                        HandshakeKind::Full
                    } else {
                        HandshakeKind::FullWithHelloRetryRequest
                    };
                    cases.push((
                        &rustls::version::TLS13,
                        ProtocolVersion::TLSv1_3,
                        *group,
                        kind,
                    ));
                }
                for group in &default_offer.groups {
                    if !is_hybrid(*group, provider_name) {
                        cases.push((
                            &rustls::version::TLS12,
                            ProtocolVersion::TLSv1_2,
                            *group,
                            HandshakeKind::Full,
                        ));
                    }
                }
                // A new client for each handshake, and one client for all of them,
                // as an application keeps it. The client for all of them sends its
                // later key shares for the group that a server selected before (a
                // rustls client keeps it for each server name), so the kind of its
                // handshake is not checked.
                let shared = crate::Client::default();
                let cases_len = cases.len();
                for (version, version_name, group, kind) in cases {
                    for (client, kind) in [
                        (crate::Client::default(), Some(kind)),
                        (shared.clone(), None),
                    ] {
                        let (address, server) =
                            local_https_server(group, version, (TEST_CERT, TEST_KEY));
                        let query = client
                            .with_url(format!("https://localhost:{}", address.port()))
                            .query("SELECT 1")
                            .execute();
                        let result = tokio::time::timeout(LOCAL_TIMEOUT, query)
                            .await
                            .unwrap_or_else(|_| {
                                panic!(
                                    "a query to a local HTTPS server that allows only {group:?} and \
                                     {version_name:?} did not end in {LOCAL_TIMEOUT:?}"
                                )
                            });
                        if let Err(err) = result {
                            panic!(
                                "Client::default() failed with a local HTTPS server that allows only \
                                 {group:?} and {version_name:?}: {err}"
                            );
                        }
                        let mut view = server_view(server).await.unwrap_or_else(|why| {
                            panic!(
                                "the local HTTPS server that allows only {group:?} and \
                                 {version_name:?} sent no view: {why}"
                            )
                        });
                        if kind.is_none() {
                            view.handshake.2 = None;
                        }
                        let expected = ServerView {
                            handshake: (Some(version_name), Some(group), kind),
                            queries: 1,
                            connections: 1,
                        };
                        assert_eq!(
                            view, expected,
                            "a local HTTPS server that allows only {group:?} and {version_name:?} saw \
                             another handshake, query or number of connections"
                        );
                    }
                }

                // A certificate that the client must refuse after the key
                // exchange: from an issuer that it does not trust, and one that
                // is not valid for the server name (the address 127.0.0.1).
                let group = default_offer.key_shares[0];
                let refusals: [Refusal; 2] = [
                    (
                        "a certificate from an issuer that the client does not trust",
                        (UNTRUSTED_CERT, UNTRUSTED_KEY),
                        "localhost",
                        |err| matches!(err, CertificateError::UnknownIssuer),
                    ),
                    (
                        "a certificate that is not valid for the server name",
                        (TEST_CERT, TEST_KEY),
                        "127.0.0.1",
                        |err| {
                            matches!(
                                err,
                                CertificateError::NotValidForName
                                    | CertificateError::NotValidForNameContext { .. }
                            )
                        },
                    ),
                ];
                for (what, identity, host, expected) in refusals {
                    let (address, server) =
                        local_https_server(group, &rustls::version::TLS13, identity);
                    let query = crate::Client::default()
                        .with_url(format!("https://{host}:{}", address.port()))
                        .query("SELECT 1")
                        .execute();
                    let result = tokio::time::timeout(LOCAL_TIMEOUT, query)
                        .await
                        .expect("a query to a local HTTPS server did not end");
                    let refused = match &result {
                        Err(crate::error::Error::Network(err)) => matches!(
                            tls_error(err.as_ref()),
                            Some(rustls::Error::InvalidCertificate(err)) if expected(err)
                        ),
                        _ => false,
                    };
                    assert!(
                        refused,
                        "Client::default() did not refuse {what} with its own error: {result:?}"
                    );
                    let view = server_view(server).await.unwrap_or_else(|why| {
                        panic!("the local HTTPS server with {what} sent no view: {why}")
                    });
                    assert!(
                        view.handshake.1 == Some(group)
                            && view.queries == 0
                            && view.connections == 1,
                        "the local HTTPS server with {what} saw {view:?}"
                    );
                }

                // After its handshakes, the client sets no process-wide default
                // crypto provider of rustls, and keeps its offer (but for its key
                // shares, as above).
                assert!(
                    CryptoProvider::get_default().is_none(),
                    "Client::default() set the process-wide default crypto provider of rustls during \
                     a handshake"
                );
                let hello =
                    local_client_hello(shared, "Client::default() after its handshakes").await;
                assert!(
                    offer_without_key_shares(&hello)
                        == Some(Offer {
                            key_shares: Vec::new(),
                            ..default_offer
                        }),
                    "Client::default() offers other TLS versions, groups, cipher suites or signature \
                     schemes after its handshakes"
                );
                println!(
                    "PQ-TLS-HANDSHAKES checked ({} handshakes)",
                    2 * cases_len + 2
                );
            }
        }

        fn version_name(version: Option<ProtocolVersion>) -> String {
            match version {
                Some(ProtocolVersion::TLSv1_3) => "TLSv1.3".to_owned(),
                Some(ProtocolVersion::TLSv1_2) => "TLSv1.2".to_owned(),
                Some(other) => format!("{other:?}"),
                None => "none".to_owned(),
            }
        }

        #[tokio::test]
        async fn cloud_tls13_key_exchange_group() {
            match std::env::var("CLICKHOUSE_TEST_ENVIRONMENT").as_deref() {
                Ok("cloud") => {}
                Ok("local") | Err(VarError::NotPresent) => {
                    eprintln!("Skipping test as it is not Cloud only");
                    return;
                }
                Ok(env) => panic!("Unknown CLICKHOUSE_TEST_ENVIRONMENT: {env}"),
                Err(VarError::NotUnicode(_)) => {
                    panic!("CLICKHOUSE_TEST_ENVIRONMENT must be a valid UTF-8 string")
                }
            }
            let env = |name: &str| {
                std::env::var(name)
                    .unwrap_or_else(|_| panic!("{name} environment variable is not set"))
            };
            let host = env("CLICKHOUSE_CLOUD_HOST");
            let password = env("CLICKHOUSE_CLOUD_PASSWORD");
            let cloud = cloud_location(&host);

            let (provider_name, hybrid, provider) = backend();
            let hybrid_support = if hybrid {
                "yes".to_owned()
            } else {
                format!("no:{provider_name}-provider-without-X25519MLKEM768")
            };
            let default_offer = default_offer(provider_name, provider);

            let attempts = Arc::new(AtomicUsize::new(0));
            let handshakes = Arc::new(Mutex::new(Vec::new()));
            let client = recording_client(&attempts, &handshakes)
                .with_url(format!("https://{host}:8443"))
                .with_user("default")
                .with_password(password.as_str());
            let result =
                tokio::time::timeout(QUERY_TIMEOUT, client.query("SELECT 1").fetch_one::<u8>())
                    .await;

            // Log the handshakes before the query result: a query can fail
            // after a complete handshake.
            let handshakes = handshakes.lock().unwrap().clone();
            for (version, group, _) in &handshakes {
                let group = group.map_or_else(|| "unknown".to_owned(), |g| format!("{g:?}"));
                print_ci_line(&format!(
                    "PQ-TLS protocol=https tls={} group={group} \
                     hybrid_support={hybrid_support} stack=rustls 0.23 {provider_name} \
                     cloud={cloud} strict={}",
                    version_name(*version),
                    u8::from(hybrid),
                ));
            }

            let Ok(result) = result else {
                panic!("no response to SELECT 1 in {QUERY_TIMEOUT:?} (cloud={cloud})");
            };
            match result {
                // The value is not shown: a response that is not the result of
                // the query can be the text of a server or a proxy.
                Ok(value) => assert!(value == 1, "SELECT 1 did not return 1 (cloud={cloud})"),
                // The server sent the response over the connection, so its
                // handshake is complete (the checks below require TLS 1.3).
                // This test does not check the credentials.
                Err(crate::error::Error::BadResponse(response)) => {
                    let code = response_code(&response);
                    eprintln!("The server answered SELECT 1 with error code {code}");
                }
                Err(err) => panic!(
                    "the query failed (cloud={cloud}): {}",
                    error_text(&err, &host, &password)
                ),
            }
            // A connection that starts after the query ends counts too.
            tokio::time::sleep(LATE_CONNECTIONS).await;
            let attempts = attempts.load(Ordering::SeqCst);
            assert_eq!(
                attempts, 1,
                "SELECT 1 made {attempts} connection attempts, not 1"
            );
            assert_eq!(
                handshakes.len(),
                1,
                "SELECT 1 made {} TLS handshakes, not 1",
                handshakes.len()
            );
            // After the handshake, the client sets no process-wide default
            // crypto provider of rustls (no other test of this module sets it
            // in this process). `handshakes_in_new_process` checks the offer of
            // `Client::default()` after its handshakes.
            assert!(
                CryptoProvider::get_default().is_none(),
                "the process-wide default crypto provider of rustls is set after the handshake \
                 (cloud={cloud})"
            );

            for (version, group, kind) in handshakes {
                assert_eq!(
                    version,
                    Some(ProtocolVersion::TLSv1_3),
                    "TLS 1.3 is required, the handshake used {}",
                    version_name(version),
                );
                let group = group.expect("the TLS 1.3 handshake gave no key exchange group");
                let group_is_hybrid = is_hybrid(group, provider_name);
                if hybrid {
                    assert!(
                        group_is_hybrid && default_offer.groups.contains(&group),
                        "the handshake used {group:?}, not a hybrid post-quantum group \
                         (cloud={cloud}); the test client_hello_of_client_default checks \
                         what the client offers"
                    );
                    continue;
                }
                // A provider without hybrid support: a classical group that a
                // server can select from the default offer.
                let retry = kind == Some(HandshakeKind::FullWithHelloRetryRequest);
                let selectable = if retry {
                    &default_offer.groups
                } else {
                    &default_offer.key_shares
                };
                assert!(
                    !group_is_hybrid && selectable.contains(&group),
                    "the handshake used {group:?}{}; a default rustls client of the \
                     {provider_name} provider sends key shares for {:?} and supports {:?}",
                    if retry {
                        " after a HelloRetryRequest"
                    } else {
                        ""
                    },
                    default_offer.key_shares,
                    default_offer.groups,
                );
            }
            // The CI step requires this line: a test that returns early
            // (after the PQ-TLS line, before the checks) passes too.
            print_ci_line("PQ-TLS-RESULT cloud_tls13_key_exchange_group passed");
        }
    }
}
