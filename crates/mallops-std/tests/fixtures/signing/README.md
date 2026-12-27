# Signing test keys

TEST-ONLY keys for `src/signing.rs` and `src/serve.rs`. The private keys are public: never trust
them outside these tests. Generated once with OpenSSL (the tests never run it):

```sh
openssl genpkey -algorithm ed25519 -out a.pem      # PKCS#8 v1; same for b.pem
openssl pkey -in a.pem -pubout -out a.pub.pem      # same for b.pub.pem
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 | openssl pkey -pubout -out p256.pub.pem
```
