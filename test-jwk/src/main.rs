use aws_lc_rs::signature::EcdsaKeyPair;
use jsonwebtoken::jwk::{Jwk, JwkSet};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use std::io::Read;
use time::{Duration, OffsetDateTime};

#[derive(clap::Parser)]
enum Command {
    Generate(GenerateArgs),
    SignJwt(SignJwtArgs),
}

#[derive(clap::Args)]
struct GenerateArgs {
    #[arg(long, default_value = "tests/jwks.json")]
    jwks_out: String,

    #[arg(long, default_value = "tests/key.pem")]
    key_out: String,

    #[arg(long, default_value = "key0")]
    key_id: String,
}

#[derive(clap::Args)]
struct SignJwtArgs {
    #[arg(long, default_value = "key0")]
    key_id: String,

    /// Path to the private key. Pass `-` to read from stdin.
    #[arg(default_value = "tests/key.pem")]
    key: String,

    ///
    #[arg(long, default_value_t = 15 * 60)]
    exp_secs: u32,

    #[arg(long, default_value_t = 30)]
    skew_secs: u32,

    #[arg(long, default_value = "https://github.com/ClickHouse/clickhouse-rs")]
    iss: String,
    #[arg(long, default_value = "clickhouse-rs-ci")]
    aud: String,
    #[arg(long, default_value = "clickhouse-rs")]
    sub: String,
}

#[derive(Debug, serde::Serialize)]
struct JwtClaims {
    iss: String,
    aud: String,
    sub: String,
    #[serde(with = "time::serde::timestamp")]
    iat: OffsetDateTime,
    #[serde(with = "time::serde::timestamp")]
    nbf: OffsetDateTime,
    #[serde(with = "time::serde::timestamp")]
    exp: OffsetDateTime,
}

fn main() {
    match clap::Parser::parse() {
        Command::Generate(args) => generate(args),
        Command::SignJwt(args) => sign_jwt(args),
    }
}

fn generate(args: GenerateArgs) {
    // Rather annoyingly, we have to generate a signing key in `aws-lc-rs`, encode it to DER/PEM,
    // then decode it using `jsonwebtoken` rather than generate `EncodingKey` directly.

    // ES384: https://www.rfc-editor.org/info/rfc7518/#section-3
    let keypair = EcdsaKeyPair::generate(&aws_lc_rs::signature::ECDSA_P384_SHA384_FIXED_SIGNING)
        .expect("failed to generate private key");

    let key_pki = keypair.to_pkcs8v1().expect("error encoding keypair");

    let key_pem = der::Document::try_from(key_pki.as_ref())
        .expect("BUG: `key_pki` is not a valid DER document")
        .to_pem("PRIVATE KEY", der::pem::LineEnding::CRLF)
        .expect("error encoding key to PEM");

    let encoding_key = EncodingKey::from_ec_der(key_pki.as_ref());

    let mut jwk = Jwk::from_encoding_key(&encoding_key, Algorithm::ES384)
        .expect("BUG: created invalid EncodingKey");

    jwk.common.key_id = Some(args.key_id);

    let jwks_json = serde_json::to_string_pretty(&JwkSet { keys: vec![jwk] })
        .expect("failed to serialize JWKS");

    std::fs::write(&args.key_out, key_pem)
        .unwrap_or_else(|e| panic!("failed to write private key to file {}: {e}", args.key_out));

    println!("private key written to {}", args.key_out);

    std::fs::write(&args.jwks_out, jwks_json)
        .unwrap_or_else(|e| panic!("failed to write JWKS to file {}: {e}", args.jwks_out));

    println!("JWKs written to {}", args.jwks_out);
}

fn sign_jwt(args: SignJwtArgs) {
    let keypair_pem = if args.key == "-" {
        let mut buf = Vec::new();
        std::io::stdin().read_to_end(&mut buf).unwrap();
        buf
    } else {
        std::fs::read(&args.key)
            .unwrap_or_else(|e| panic!("failed to read key file {}: {e}", args.key))
    };

    let encoding_key = EncodingKey::from_ec_pem(&keypair_pem).expect("error decoding key");

    let now = OffsetDateTime::now_utc();
    let iat = now - Duration::seconds(args.skew_secs.into());

    let exp = now + Duration::seconds(args.exp_secs.into());

    let claims = JwtClaims {
        iss: args.iss,
        aud: args.aud,
        sub: args.sub,
        iat,
        nbf: iat,
        exp,
    };

    let jwt = jsonwebtoken::encode(
        &Header {
            kid: args.key_id.into(),
            ..Header::new(Algorithm::ES384)
        },
        &claims,
        &encoding_key,
    )
    .expect("error encoding JWT");

    // Only print the JWT to stdout so it can be piped
    eprintln!("Encoded JWT claims:");
    serde_json::to_writer_pretty(std::io::stderr(), &claims).unwrap();
    eprintln!("\n");

    println!("{jwt}");
}
