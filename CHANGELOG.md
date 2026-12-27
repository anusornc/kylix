# Changelog

## Unreleased

### Security

- `POST /validators` and `Kylix.add_validator/4` require an RSA-SHA256 endorsement from `known_by` over the canonical payload of the new validator id, PEM public key, and `known_by` (`kylix:validator:v2`). Existing ids, duplicate public keys, unknown endorsers, and invalid keys are rejected.
- On-disk `*.pub` files are PEM-decoded (`SubjectPublicKeyInfo` and `RSAPublicKey`). Malformed files, multi-block PEMs, and RSA moduli smaller than 2048 bits are skipped and logged at error level. The roster lists only validators whose keys decoded.
- Transaction signatures cover a length-prefixed canonical payload (`kylix:tx:v1`) instead of the legacy pipe-joined field string.
- RSA-SHA256 signs and verifies the payload once, matching `openssl dgst -sha256 -sign`.
- Validator public keys are persisted with an exclusive random temp file, fsync, and rename. A symlink at the final `.pub` path is refused.
- Validator ids must match `[A-Za-z0-9_-]{1,64}` and must not be Windows reserved device names.

### API

- `POST /transactions` and `POST /validators` accept `signature` as standard Base64 of the raw RSA signature. Invalid Base64 returns HTTP 400 with `"message":"invalid_signature"`.
- `POST /validators` requires `signature` in addition to `validator_id`, `pubkey`, and `known_by`. Success bodies are unchanged: `{"status":"success","validator_id":"..."}`.
- Successful `POST /transactions` bodies are unchanged: `{"status":"success","transaction_id":"..."}`.
- Validator admission is now `Kylix.add_validator/4` (`validator_id`, `pubkey`, `known_by`, `signature`).
- The LiveView roster form requires a Base64 endorsement signature. The submit form Base64-decodes the signature before accept.

### Fixed

- Endorsed validators are written to `validators_dir/<id>.pub` and rebuilt from decoded disk keys after a `BlockchainServer` restart.
- Whitespace-only `subject`, `predicate`, or `object` values are rejected.
- Legacy stored transactions are not re-verified under the new `kylix:tx:v1` signing format. Existing on-disk records remain readable; only newly submitted signatures use the canonical payload.
