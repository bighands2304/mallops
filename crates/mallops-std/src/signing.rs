//! ed25519 signatures of `package` artifacts (feature `signing`): [`sign`] and [`verify`].
//!
//! The signed message is `mallops.artifact-signature.v1\n` followed by the [`ArtifactId`] in hex.
//! The id commits to the manifest and to every payload byte, and `Package::load` recomputes it on
//! the copy it uses, so a valid signature covers the whole package.
//!
//! A signature lives in the store metadata, never in `manifest.json`, at
//! `signatures/<artifact-id>/<key-id>.json`: `{"alg":"ed25519","schema_version":1,"signature":HEX}`.
//! The key id is the BLAKE3 digest of the raw 32-byte public key.
//!
//! A signature authenticates the package, not the reference that led to it: whoever can write to
//! the store can point a name to another package signed with the same key.

use mallops_core::{
    ArtifactId, ArtifactKind, ArtifactStore, Digest, Error, RelPath, Secret, StoreError,
};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use rustls::pki_types::PrivatePkcs8KeyDer;
use rustls::pki_types::pem::{PemObject, SectionKind};
use serde::{Deserialize, Serialize};

const ALG: &str = "ed25519";
const SCHEMA_VERSION: u32 = 1;
const PEM_BEGIN: &str = "-----BEGIN PUBLIC KEY-----";
/// DER prefix of an ed25519 `SubjectPublicKeyInfo` (RFC 8410); the 32-byte raw key follows.
const SPKI_PREFIX: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

/// Stored signature. Fields in alphabetical order: that is the serialized order.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredSignature {
    alg: String,
    schema_version: u32,
    signature: String,
}

/// The ed25519 public keys whose signatures are accepted. Never empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedKeys(Vec<[u8; 32]>);

impl TrustedKeys {
    /// Parses one or more `PUBLIC KEY` PEM sections (as written by `openssl pkey -pubout`).
    ///
    /// Several keys allow a rotation: a signature by any of them is enough.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if there is no key, the PEM is malformed, a key is not ed25519, or there
    /// is any other kind of section (certificates and private keys included).
    pub fn from_pem(pem: &str) -> Result<Self, Error> {
        let bad = |m: String| Error::Config(format!("trusted public keys: {m}"));
        // The PEM parser skips the sections whose label it does not know: reject them here.
        for line in pem.split(['\n', '\r']) {
            if line.contains("-----BEGIN") && line.trim_end() != PEM_BEGIN {
                return Err(bad("only `PUBLIC KEY` PEM sections are accepted".into()));
            }
        }
        let mut keys = Vec::new();
        for section in <(SectionKind, Vec<u8>)>::pem_slice_iter(pem.as_bytes()) {
            // The parser's error is not repeated: it may quote the file.
            let (kind, der) = section.map_err(|_| bad("malformed PEM".into()))?;
            let key = der
                .strip_prefix(&SPKI_PREFIX)
                .filter(|_| kind == SectionKind::PublicKey)
                .and_then(|raw| <[u8; 32]>::try_from(raw).ok())
                .ok_or_else(|| bad(format!("key {} is not an ed25519 key", keys.len() + 1)))?;
            keys.push(key);
        }
        if keys.is_empty() {
            return Err(bad("no `PUBLIC KEY` PEM section found".into()));
        }
        Ok(Self(keys))
    }
}

/// Signs package `id` with `key`, an unencrypted ed25519 private key in PKCS#8 PEM (as written by
/// `openssl genpkey -algorithm ed25519`), stores the signature and returns the key id.
///
/// The stored package is verified first, but this only proves that it matches `id`: the store
/// must be trusted at signing time. Signing again with the same key rewrites the same signature.
///
/// # Errors
///
/// [`Error::Secret`] if `key` is not such a key (the message never quotes it); [`Error::Config`]
/// if `id` is absent or not a `package`; [`Error::Store`] if the package is corrupted or the store
/// fails.
pub async fn sign(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    key: &Secret,
) -> Result<String, Error> {
    let pair = PrivatePkcs8KeyDer::from_pem_slice(key.expose().as_bytes())
        .ok()
        // `maybe_unchecked`: OpenSSL writes PKCS#8 v1, without the public key.
        .and_then(|der| Ed25519KeyPair::from_pkcs8_maybe_unchecked(der.secret_pkcs8_der()).ok())
        .ok_or_else(|| {
            Error::Secret(
                "the signing key is not an unencrypted ed25519 private key in PKCS#8 PEM".into(),
            )
        })?;

    match store.verify(id).await {
        Err(Error::Store(StoreError::NotFound(_))) => return Err(not_found(id)),
        r => r?,
    }
    let artifact = store.get(id).await?.ok_or_else(|| not_found(id))?;
    let kind = &artifact.manifest().kind;
    if *kind != ArtifactKind::Package {
        return Err(Error::Config(format!(
            "artifact {id} is not a package (kind {kind}): only packages are signed"
        )));
    }

    let key_id = key_id(pair.public_key().as_ref());
    let signature = pair.sign(&message(id));
    let stored = StoredSignature {
        alg: ALG.into(),
        schema_version: SCHEMA_VERSION,
        signature: signature
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    };
    let bytes = serde_json::to_vec(&stored)
        .map_err(|e| Error::Runtime(format!("failed to serialize the signature: {e}")))?;
    store
        .put_meta(&signature_path(id, &key_id)?, &bytes)
        .await?;
    Ok(key_id)
}

/// Checks that `id` has a valid signature by at least one of `keys`.
///
/// It does not read the package: `Package::load` checks that the content matches `id`.
///
/// # Errors
///
/// [`Error::Config`] if no key has a valid signature. A signature that is missing, unreadable or
/// invalid for one key does not stop the others; the message says what was found for each key.
pub async fn verify(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    keys: &TrustedKeys,
) -> Result<(), Error> {
    let mut reasons = Vec::new();
    for key in &keys.0 {
        let key_id = key_id(key);
        let reason = match store.get_meta(&signature_path(id, &key_id)?).await {
            Ok(Some(bytes)) if is_valid(&bytes, id, key) => return Ok(()),
            Ok(Some(_)) => "invalid signature".to_owned(),
            Ok(None) => "no signature".to_owned(),
            Err(e) => format!("unreadable signature: {e}"),
        };
        reasons.push(format!("key {key_id}: {reason}"));
    }
    Err(Error::Config(format!(
        "package {id} is not signed by a trusted key ({})",
        reasons.join("; ")
    )))
}

fn not_found(id: &ArtifactId) -> Error {
    Error::Config(format!("artifact {id} not found"))
}

fn message(id: &ArtifactId) -> Vec<u8> {
    format!("mallops.artifact-signature.v1\n{id}").into_bytes()
}

fn key_id(public_key: &[u8]) -> String {
    blake3::hash(public_key).to_hex().to_string()
}

fn signature_path(id: &ArtifactId, key_id: &str) -> Result<RelPath, Error> {
    RelPath::parse(&format!("signatures/{id}/{key_id}.json"))
}

fn is_valid(stored: &[u8], id: &ArtifactId, key: &[u8; 32]) -> bool {
    let Ok(s) = serde_json::from_slice::<StoredSignature>(stored) else {
        return false;
    };
    s.alg == ALG
        && s.schema_version == SCHEMA_VERSION
        && decode_signature(&s.signature).is_some_and(|sig| {
            UnparsedPublicKey::new(&ED25519, key)
                .verify(&message(id), &sig)
                .is_ok()
        })
}

/// 64 bytes from 128 lowercase hex characters: two [`Digest`]s, which core already parses.
fn decode_signature(hex: &str) -> Option<Vec<u8>> {
    let (r, s) = hex.split_at_checked(Digest::HEX_LEN)?;
    let (r, s): (Digest, Digest) = (r.parse().ok()?, s.parse().ok()?);
    Some([*r.as_bytes(), *s.as_bytes()].concat())
}

#[cfg(test)]
mod tests {
    use mallops_core::{LocalStore, Manifest, MemoryStore, PayloadSource};

    use super::*;

    const A: &str = include_str!("../tests/fixtures/signing/a.pem");
    const A_PUB: &str = include_str!("../tests/fixtures/signing/a.pub.pem");
    const B: &str = include_str!("../tests/fixtures/signing/b.pem");
    const B_PUB: &str = include_str!("../tests/fixtures/signing/b.pub.pem");
    const P256_PUB: &str = include_str!("../tests/fixtures/signing/p256.pub.pem");

    fn keys(pem: &str) -> TrustedKeys {
        TrustedKeys::from_pem(pem).unwrap()
    }

    async fn put(store: &dyn ArtifactStore, kind: ArtifactKind, data: &[u8]) -> ArtifactId {
        store
            .put(Manifest::new(kind, "dir"), PayloadSource::Bytes(data))
            .await
            .unwrap()
    }

    /// A store with one package signed by key A, and the path of the signature.
    async fn signed() -> (MemoryStore, ArtifactId, RelPath) {
        let store = MemoryStore::new();
        let id = put(&store, ArtifactKind::Package, b"p").await;
        let key_id = sign(&store, &id, &Secret::new(A)).await.unwrap();
        let path = signature_path(&id, &key_id).unwrap();
        (store, id, path)
    }

    #[track_caller]
    fn rejected(r: Result<(), Error>) {
        assert!(
            matches!(&r, Err(Error::Config(m)) if m.contains("not signed by a trusted key")),
            "{r:?}"
        );
    }

    #[tokio::test]
    async fn round_trip_with_openssl_key() {
        let (store, id, path) = signed().await;
        verify(&store, &id, &keys(A_PUB)).await.unwrap();
        // rotation: one valid signature is enough, in any position
        for pem in [format!("{A_PUB}{B_PUB}"), format!("{B_PUB}{A_PUB}")] {
            verify(&store, &id, &keys(&pem)).await.unwrap();
        }
        // stored format (ADR-0020 D3)
        let raw = store.get_meta(&path).await.unwrap().unwrap();
        let v: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(v["alg"], "ed25519");
        assert_eq!(v["schema_version"], 1);
        assert_eq!(v["signature"].as_str().unwrap().len(), 128);
        assert_eq!(v.as_object().unwrap().len(), 3);
        // deterministic: signing again rewrites the same bytes
        sign(&store, &id, &Secret::new(A)).await.unwrap();
        assert_eq!(store.get_meta(&path).await.unwrap().unwrap(), raw);
    }

    #[tokio::test]
    async fn verify_rejects_unsigned() {
        let store = MemoryStore::new();
        let id = put(&store, ArtifactKind::Package, b"p").await;
        rejected(verify(&store, &id, &keys(A_PUB)).await);
    }

    #[tokio::test]
    async fn verify_rejects_wrong_key() {
        let (store, id, path) = signed().await;
        rejected(verify(&store, &id, &keys(B_PUB)).await);
        // A's signature filed under B's key id
        let sig = store.get_meta(&path).await.unwrap().unwrap();
        let b_path = signature_path(&id, &key_id(&keys(B_PUB).0[0])).unwrap();
        store.put_meta(&b_path, &sig).await.unwrap();
        rejected(verify(&store, &id, &keys(B_PUB)).await);
    }

    #[tokio::test]
    async fn verify_rejects_altered_signature() {
        let (store, id, path) = signed().await;
        let raw = store.get_meta(&path).await.unwrap().unwrap();
        let good: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        let sig = good["signature"].as_str().unwrap().to_owned();
        let flipped = format!(
            "{}{}",
            if sig.starts_with('0') { '1' } else { '0' },
            &sig[1..]
        );
        for (field, value) in [
            ("signature", flipped.into()),
            ("signature", sig[..126].into()),
            ("signature", format!("{sig}00").into()),
            ("signature", "é".repeat(64).into()),
            ("alg", "none".into()),
            ("schema_version", 2.into()),
            ("extra", 1.into()),
        ] {
            let value: serde_json::Value = value;
            let mut bad = good.clone();
            bad[field] = value;
            let bytes = serde_json::to_vec(&bad).unwrap();
            store.put_meta(&path, &bytes).await.unwrap();
            rejected(verify(&store, &id, &keys(A_PUB)).await);
        }
    }

    #[tokio::test]
    async fn verify_rejects_signature_copied_from_another_id() {
        let (store, _, path) = signed().await;
        let other = put(&store, ArtifactKind::Package, b"other").await;
        let sig = store.get_meta(&path).await.unwrap().unwrap();
        let other_path = signature_path(&other, &key_id(&keys(A_PUB).0[0])).unwrap();
        store.put_meta(&other_path, &sig).await.unwrap();
        rejected(verify(&store, &other, &keys(A_PUB)).await);
    }

    #[tokio::test]
    async fn unreadable_signature_does_not_block_other_keys() {
        let (store, id, path) = signed().await;
        sign(&store, &id, &Secret::new(B)).await.unwrap();
        store.put_meta(&path, b"\xff not json").await.unwrap();
        rejected(verify(&store, &id, &keys(A_PUB)).await);
        verify(&store, &id, &keys(&format!("{A_PUB}{B_PUB}")))
            .await
            .unwrap();
    }

    #[test]
    fn trusted_keys_reject_bad_pem() {
        let relabel = |label: &str| A_PUB.replace("PUBLIC KEY", label);
        for pem in [
            String::new(),
            "not a pem".into(),
            P256_PUB.into(),
            format!("{A_PUB}{P256_PUB}"),
            A.into(),
            format!("{A_PUB}{A}"),
            format!("{A_PUB}{}", relabel("CERTIFICATE")),
            // labels unknown to the PEM parser, which would skip them
            format!("{A_PUB}{}", relabel("OPENSSH PRIVATE KEY")),
            format!("{A_PUB} {B_PUB}"),
            // truncated
            A_PUB.replace("-----END PUBLIC KEY-----", ""),
        ] {
            let r = TrustedKeys::from_pem(&pem);
            assert!(matches!(r, Err(Error::Config(_))), "{pem}: {r:?}");
        }
        // CRLF files and comments around the sections are fine
        keys(&format!("# prod\n{A_PUB}").replace('\n', "\r\n"));
    }

    #[tokio::test]
    async fn sign_rejects_non_packages_and_absent_artifacts() {
        let store = MemoryStore::new();
        let model = put(&store, ArtifactKind::Model, b"m").await;
        for (id, want) in [
            (model, "is not a package"),
            (ArtifactId::from_bytes([7; 32]), "not found"),
        ] {
            let r = sign(&store, &id, &Secret::new(A)).await;
            assert!(
                matches!(&r, Err(Error::Config(m)) if m.contains(want)),
                "{r:?}"
            );
        }
        let prefix = RelPath::parse("signatures").unwrap();
        assert!(store.list_meta(&prefix).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn sign_rejects_modified_payload() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalStore::new(dir.path()).unwrap();
        let id = put(&store, ArtifactKind::Package, b"p").await;
        let file = dir.path().join(format!("artifacts/{id}/payload/data"));
        let mut perms = std::fs::metadata(&file).unwrap().permissions();
        #[allow(clippy::permissions_set_readonly_false)] // portable; the store file is ours
        perms.set_readonly(false);
        std::fs::set_permissions(&file, perms).unwrap();
        std::fs::write(&file, b"evil").unwrap();
        let r = sign(&store, &id, &Secret::new(A)).await;
        assert!(
            matches!(r, Err(Error::Store(StoreError::Corrupted { .. }))),
            "{r:?}"
        );
    }

    #[tokio::test]
    async fn sign_rejects_bad_keys_without_quoting_them() {
        let (store, id, _) = signed().await;
        let body = A.lines().nth(1).unwrap();
        for pem in [
            A_PUB.to_owned(),
            P256_PUB.to_owned(),
            body.to_owned(),
            A.replace("-----BEGIN PRIVATE KEY-----", &format!("-----BEGIN {body}")),
            A.replace(body, &body[..body.len() - 8]),
            A.replace("PRIVATE KEY", "ENCRYPTED PRIVATE KEY"),
        ] {
            let err = sign(&store, &id, &Secret::new(pem)).await.unwrap_err();
            assert!(matches!(err, Error::Secret(_)), "{err:?}");
            assert!(!format!("{err} {err:?}").contains(&body[..16]), "{err:?}");
        }
    }
}
