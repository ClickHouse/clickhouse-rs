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

    /// The text with the password and the host name (without regard to ASCII
    /// case and to a final dot) replaced.
    fn redacted(text: &str, host: &str, password: &str) -> String {
        let text = if password.is_empty() {
            text.to_owned()
        } else {
            text.replace(password, "<password>")
        };
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        if host.is_empty() {
            return text;
        }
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
    }

    /// A Cloud test of the TLS handshake of the rustls connector. It runs only
    /// with `CLICKHOUSE_TEST_ENVIRONMENT=cloud`.
    ///
    /// The test sends a query through the TLS connector of `default()` and
    /// records the TLS version and the key exchange group of each connection.
    /// An error response of the server to the query (for example, an
    /// authentication error) does not fail the test: the server sends it after
    /// a complete handshake. It requires TLS 1.3. It accepts the hybrid post-quantum group
    /// `X25519MLKEM768` and a classical group such as `X25519`, because the
    /// server selects the group. With `CH_EXPECT_HYBRID_KEX=1`, it requires
    /// `X25519MLKEM768` if the crypto provider of the build can do it (`ring`
    /// cannot).
    ///
    /// There is no such test for `native-tls`: `hyper-tls` does not give the
    /// negotiated group. The `test-cloud` CI job uses `rustls-tls`.
    #[cfg(not(feature = "native-tls"))]
    #[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
    mod handshake {
        use super::{cloud_location, redacted};
        use crate::http_client::{build_http_client, default_connector};
        use hyper::Uri;
        use hyper_rustls::{HttpsConnector, MaybeHttpsStream};
        use hyper_util::client::legacy::connect::HttpConnector;
        use rustls::{NamedGroup, ProtocolVersion, crypto::SupportedKxGroup};
        use std::{
            env::VarError,
            error::Error as StdError,
            future::Future,
            pin::Pin,
            sync::{Arc, Mutex},
            task::{Context, Poll},
            time::Duration,
        };
        use tower_service::Service;

        type Handshake = (Option<ProtocolVersion>, Option<NamedGroup>);

        /// A Cloud service can need some time to wake up.
        const QUERY_TIMEOUT: Duration = Duration::from_secs(120);

        /// Wraps the connector and records the TLS parameters of each connection.
        #[derive(Clone)]
        struct RecordHandshakes {
            inner: HttpsConnector<HttpConnector>,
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
                let connecting = self.inner.call(uri);
                let handshakes = Arc::clone(&self.handshakes);
                Box::pin(async move {
                    let stream = connecting.await?;
                    let handshake = match &stream {
                        MaybeHttpsStream::Https(tls) => {
                            let (_, conn) = tls.inner().get_ref();
                            let group = conn.negotiated_key_exchange_group().map(|g| g.name());
                            (conn.protocol_version(), group)
                        }
                        MaybeHttpsStream::Http(_) => (None, None),
                    };
                    handshakes.lock().unwrap().push(handshake);
                    Ok(stream)
                })
            }
        }

        /// The name and the key exchange groups of the crypto provider of the build.
        #[cfg(feature = "rustls-tls-aws-lc")]
        fn backend() -> (&'static str, &'static [&'static dyn SupportedKxGroup]) {
            ("aws-lc-rs", rustls::crypto::aws_lc_rs::ALL_KX_GROUPS)
        }

        #[allow(deprecated)]
        #[cfg(not(feature = "rustls-tls-aws-lc"))]
        fn backend() -> (&'static str, &'static [&'static dyn SupportedKxGroup]) {
            ("ring", rustls::crypto::ring::ALL_KX_GROUPS)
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
            let strict = match std::env::var("CH_EXPECT_HYBRID_KEX").as_deref() {
                Ok("1") => true,
                Ok("" | "0") | Err(VarError::NotPresent) => false,
                Ok(_) | Err(_) => panic!("CH_EXPECT_HYBRID_KEX must be empty, 0 or 1"),
            };

            let (provider_name, backend_groups) = backend();
            let hybrid = backend_groups
                .iter()
                .any(|group| group.name() == NamedGroup::X25519MLKEM768);
            let hybrid_support = if hybrid {
                "yes".to_owned()
            } else {
                format!("no:{provider_name}-provider-without-X25519MLKEM768")
            };

            let handshakes = Arc::new(Mutex::new(Vec::new()));
            let connector = RecordHandshakes {
                inner: default_connector(),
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
            let cloud = cloud_location(&host);
            for (version, group) in &handshakes {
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
                panic!("no response to SELECT 1 in {QUERY_TIMEOUT:?}");
            };
            match result {
                Ok(value) => assert_eq!(value, 1),
                // The server sent the response over the TLS connection, so the
                // handshake is complete. This test does not check the credentials.
                Err(crate::error::Error::BadResponse(response)) => {
                    let code = response
                        .split_once("Code: ")
                        .and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next())
                        .filter(|code| !code.is_empty())
                        .unwrap_or("unknown");
                    eprintln!("The server answered SELECT 1 with error code {code}");
                }
                Err(err) => panic!(
                    "the query failed: {}",
                    redacted(&error_chain(&err), &host, &password)
                ),
            }
            assert!(!handshakes.is_empty(), "the query used no new connection");

            for (version, group) in handshakes {
                assert_eq!(
                    version,
                    Some(ProtocolVersion::TLSv1_3),
                    "TLS 1.3 is required, the handshake used {}",
                    version_name(version),
                );
                let group = group.expect("the TLS 1.3 handshake gave no key exchange group");
                if strict && hybrid {
                    assert_eq!(
                        group,
                        NamedGroup::X25519MLKEM768,
                        "CH_EXPECT_HYBRID_KEX=1: the handshake used {group:?}, not X25519MLKEM768",
                    );
                }
            }
            if strict && !hybrid {
                eprintln!("Skipping the strict check: hybrid_support={hybrid_support}");
            }
        }
    }
}
