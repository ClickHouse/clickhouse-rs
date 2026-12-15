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

    fn error_chain(err: &(dyn StdError + 'static)) -> String {
        let mut text = err.to_string();
        let mut source = err.source();
        while let Some(cause) = source {
            text.push_str(": ");
            text.push_str(&cause.to_string());
            source = cause.source();
        }
        text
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
            ("abc123.us-east-1.vpce.aws.clickhouse.cloud", "unknown"),
            ("abc123..aws.clickhouse.cloud", "unknown"),
            ("abc123.clickhouse.cloud", "unknown"),
            (
                "abc123.us-east-1.aws.clickhouse.cloud.example.com",
                "unknown",
            ),
            ("localhost", "unknown"),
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
            r#"network error: invalid peer certificate: certificate not valid for name "<host>"; certificate is only valid for DnsName("<name>"): invalid peer certificate: certificate not valid for name "<host>"; certificate is only valid for DnsName("<name>")"#,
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
        ] {
            let text = error_text(&err, host, "Secret1");
            assert_eq!(text, format!("a `{kind}` error (its text is not shown)"));
        }
    }

    /// A Cloud test of the TLS handshake of the rustls connector. It runs only
    /// with `CLICKHOUSE_TEST_ENVIRONMENT=cloud`.
    ///
    /// The test sends a query through the TLS connector of `default()` and
    /// records the TLS version, the key exchange group and the kind of
    /// handshake of each connection. The query must use exactly one connection.
    /// An error response of the server to the query (for example, an
    /// authentication error) does not fail the test: the server sends it after
    /// a complete handshake.
    ///
    /// It requires TLS 1.3, and a group that a server can select from the
    /// default offer of rustls: a hybrid post-quantum group such as
    /// `X25519MLKEM768`, a group of a key share of the default `ClientHello`,
    /// or, after a `HelloRetryRequest`, a group of the default supported
    /// groups. The server selects the group, so a classical server passes.
    /// With `CH_EXPECT_HYBRID_KEX=1`, it requires `X25519MLKEM768` if the
    /// crypto provider of the build can do it (`ring` cannot).
    ///
    /// The group of one handshake cannot show the offer of the client, so the
    /// test also compares the TLS versions, the supported groups and the key
    /// share groups of the first `ClientHello` of `Client::default()` (sent to
    /// a local listener) with the ones of a rustls client with the default
    /// settings of the same crypto provider. It does not compare the cipher
    /// suites.
    ///
    /// There is no such test for `native-tls`: `hyper-tls` does not give the
    /// negotiated group. The `test-cloud` CI job uses `rustls-tls`.
    #[cfg(not(feature = "native-tls"))]
    #[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
    mod handshake {
        use super::{cloud_location, error_text};
        use crate::http_client::{build_http_client, default_connector};
        use hyper::Uri;
        use hyper_rustls::{HttpsConnector, MaybeHttpsStream};
        use hyper_util::client::legacy::connect::HttpConnector;
        use rustls::{
            ClientConfig, ClientConnection, HandshakeKind, NamedGroup, ProtocolVersion,
            RootCertStore,
            crypto::{CryptoProvider, SupportedKxGroup},
            pki_types::ServerName,
        };
        use std::{
            env::VarError,
            future::Future,
            pin::Pin,
            sync::{
                Arc, Mutex,
                atomic::{AtomicUsize, Ordering},
            },
            task::{Context, Poll},
            time::Duration,
        };
        use tokio::{io::AsyncReadExt, net::TcpListener};
        use tower_service::Service;

        type Handshake = (
            Option<ProtocolVersion>,
            Option<NamedGroup>,
            Option<HandshakeKind>,
        );

        /// A Cloud service can need some time to wake up.
        const QUERY_TIMEOUT: Duration = Duration::from_secs(120);

        /// The time for the first TLS record to a local listener.
        const LOCAL_TIMEOUT: Duration = Duration::from_secs(10);

        /// The hybrid post-quantum groups.
        const HYBRID_GROUPS: [NamedGroup; 3] = [
            NamedGroup::X25519MLKEM768,
            NamedGroup::secp256r1MLKEM768,
            NamedGroup::secp384r1MLKEM1024,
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

        /// The crypto provider that `default_connector()` selects: its name, all
        /// its key exchange groups, and the provider with its default settings.
        #[cfg(feature = "rustls-tls-aws-lc")]
        fn backend() -> (
            &'static str,
            &'static [&'static dyn SupportedKxGroup],
            CryptoProvider,
        ) {
            use rustls::crypto::aws_lc_rs;
            (
                "aws-lc-rs",
                aws_lc_rs::ALL_KX_GROUPS,
                aws_lc_rs::default_provider(),
            )
        }

        #[allow(deprecated)]
        #[cfg(not(feature = "rustls-tls-aws-lc"))]
        fn backend() -> (
            &'static str,
            &'static [&'static dyn SupportedKxGroup],
            CryptoProvider,
        ) {
            use rustls::crypto::ring;
            ("ring", ring::ALL_KX_GROUPS, ring::default_provider())
        }

        /// What a `ClientHello` offers.
        #[derive(Debug, PartialEq)]
        struct Offer {
            versions: Vec<ProtocolVersion>,
            groups: Vec<NamedGroup>,
            key_shares: Vec<NamedGroup>,
        }

        /// Reads the `ClientHello` of the first TLS record of a client.
        fn offer(record: &[u8]) -> Option<Offer> {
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

            let mut input = record;
            // A handshake record (22) with a `ClientHello` (1).
            let header = take(&mut input, 9)?;
            if header[0] != 22 || header[5] != 1 {
                return None;
            }
            take(&mut input, 2 + 32)?; // the legacy version and the random
            let len = byte(&mut input).map(u16::from);
            vector(&mut input, len)?; // the session ID
            let len = number(&mut input);
            vector(&mut input, len)?; // the cipher suites
            let len = byte(&mut input).map(u16::from);
            vector(&mut input, len)?; // the compression methods
            let len = number(&mut input);
            let mut extensions = vector(&mut input, len)?;

            let mut offer = Offer {
                versions: Vec::new(),
                groups: Vec::new(),
                key_shares: Vec::new(),
            };
            while !extensions.is_empty() {
                let kind = number(&mut extensions)?;
                let len = number(&mut extensions);
                let mut data = vector(&mut extensions, len)?;
                match kind {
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

        /// The offer of a rustls client with the default settings of the provider.
        fn default_offer(provider: CryptoProvider) -> Option<Offer> {
            let config = ClientConfig::builder_with_provider(Arc::new(provider))
                .with_safe_default_protocol_versions()
                .ok()?
                .with_root_certificates(RootCertStore::empty())
                .with_no_client_auth();
            let name = ServerName::try_from("127.0.0.1").ok()?;
            let mut conn = ClientConnection::new(Arc::new(config), name).ok()?;
            let mut record = Vec::new();
            conn.write_tls(&mut record).ok()?;
            offer(&record)
        }

        /// The offer of the first TLS record that `Client::default()` sends.
        async fn client_default_offer() -> Option<Offer> {
            let listener = TcpListener::bind("127.0.0.1:0").await.ok()?;
            let url = format!("https://{}", listener.local_addr().ok()?);
            let first_record = async {
                let (mut tcp, _) = listener.accept().await.ok()?;
                let mut record = vec![0; 5];
                tcp.read_exact(&mut record).await.ok()?;
                let len = u16::from_be_bytes([record[3], record[4]]);
                record.resize(5 + usize::from(len), 0);
                tcp.read_exact(&mut record[5..]).await.ok()?;
                // The connection closes here, and the query fails.
                Some(record)
            };
            let client = crate::Client::default().with_url(url);
            let query = client.query("SELECT 1").fetch_one::<u8>();
            let (record, _) =
                tokio::time::timeout(LOCAL_TIMEOUT, async { tokio::join!(first_record, query) })
                    .await
                    .ok()?;
            offer(&record?)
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
            let strict = match std::env::var("CH_EXPECT_HYBRID_KEX").as_deref() {
                Ok("1") => true,
                Ok("" | "0") | Err(VarError::NotPresent) => false,
                Ok(_) | Err(_) => panic!("CH_EXPECT_HYBRID_KEX must be empty, 0 or 1"),
            };
            match std::env::var("CLICKHOUSE_TEST_ENVIRONMENT").as_deref() {
                Ok("cloud") => {}
                Ok("local") | Err(VarError::NotPresent) => {
                    assert!(
                        !strict,
                        "CH_EXPECT_HYBRID_KEX=1 needs CLICKHOUSE_TEST_ENVIRONMENT=cloud"
                    );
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

            let (provider_name, backend_groups, provider) = backend();
            let hybrid = backend_groups
                .iter()
                .any(|group| group.name() == NamedGroup::X25519MLKEM768);
            let hybrid_support = if hybrid {
                "yes".to_owned()
            } else {
                format!("no:{provider_name}-provider-without-X25519MLKEM768")
            };
            let default_offer = default_offer(provider);
            let client_offer = client_default_offer().await;

            let attempts = Arc::new(AtomicUsize::new(0));
            let handshakes = Arc::new(Mutex::new(Vec::new()));
            let connector = RecordHandshakes {
                inner: default_connector(),
                attempts: Arc::clone(&attempts),
                handshakes: Arc::clone(&handshakes),
            };
            let client = crate::Client::with_http_client(build_http_client(connector))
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
                println!(
                    "PQ-TLS protocol=https tls={} group={group} \
                     hybrid_support={hybrid_support} stack=rustls 0.23 {provider_name} \
                     cloud={cloud} strict={}",
                    version_name(*version),
                    u8::from(strict),
                );
            }

            let Ok(result) = result else {
                panic!("no response to SELECT 1 in {QUERY_TIMEOUT:?} (cloud={cloud})");
            };
            match result {
                Ok(value) => assert_eq!(value, 1),
                // The server sent the response over the connection, so its
                // handshake is complete (the checks below require TLS 1.3).
                // This test does not check the credentials.
                Err(crate::error::Error::BadResponse(response)) => {
                    let code = response
                        .split_once("Code: ")
                        .and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next())
                        .filter(|code| !code.is_empty())
                        .unwrap_or("unknown");
                    eprintln!("The server answered SELECT 1 with error code {code}");
                }
                Err(err) => panic!(
                    "the query failed (cloud={cloud}): {}",
                    error_text(&err, &host, &password)
                ),
            }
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

            let default_offer =
                default_offer.expect("cannot read the ClientHello of a default rustls client");
            assert!(
                !default_offer.key_shares.is_empty()
                    && default_offer
                        .key_shares
                        .iter()
                        .all(|group| default_offer.groups.contains(group)),
                "a default rustls client offers {default_offer:?}"
            );
            for (version, group, kind) in handshakes {
                assert_eq!(
                    version,
                    Some(ProtocolVersion::TLSv1_3),
                    "TLS 1.3 is required, the handshake used {}",
                    version_name(version),
                );
                let group = group.expect("the TLS 1.3 handshake gave no key exchange group");
                let retry = kind == Some(HandshakeKind::FullWithHelloRetryRequest);
                let selectable = if retry {
                    &default_offer.groups
                } else {
                    &default_offer.key_shares
                };
                assert!(
                    HYBRID_GROUPS.contains(&group) || selectable.contains(&group),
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
                if strict && hybrid {
                    assert_eq!(
                        group,
                        NamedGroup::X25519MLKEM768,
                        "CH_EXPECT_HYBRID_KEX=1: the handshake used {group:?}, not X25519MLKEM768",
                    );
                }
            }

            // The `rustls-tls` feature selects aws-lc-rs, which has X25519MLKEM768.
            assert!(
                hybrid || !cfg!(feature = "rustls-tls"),
                "the rustls-tls feature selects the {provider_name} provider, \
                 which has no X25519MLKEM768"
            );
            if strict && !hybrid {
                eprintln!("Skipping the strict check: hybrid_support={hybrid_support}");
            }

            let client_offer =
                client_offer.expect("Client::default() sent no ClientHello to a local listener");
            assert_eq!(
                client_offer, default_offer,
                "Client::default() offers other TLS versions or key exchange groups than a \
                 default rustls client of the {provider_name} provider"
            );
        }
    }
}
