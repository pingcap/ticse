# Azure and GCP customer-managed encryption keys

CSE stores a KMS-wrapped master key in `EncryptionMeta`. That master key wraps
local data keys; the data path and data-key rotation are shared across vendors.
Creating or switching to an Azure/GCP CMEK wraps the master key and immediately
unwraps it to verify both permissions before returning new metadata. Switching
CMEK retains the master-key plaintext and existing data keys.

## Keyspace configuration

The existing PD keyspace `encryption` value accepts these JSON configurations:

```json
{"enabled":true,"vendor":"gcp","cmek_id":"projects/my-project/locations/us-east4/keyRings/cse/cryptoKeys/customer-key"}
```

```json
{"enabled":true,"vendor":"azure","cmek_id":"https://customer-vault.vault.azure.net/keys/customer-key"}
```

Apply configuration through the existing CMEK enable/switch workflow; changing
PD intent alone does not replace the required encryption metadata rollout.
Upgrade all components that read encryption metadata before enabling Azure or
using nonempty GCP encryption contexts. Older GCP readers do not send AAD.
The region is encoded in a GCP key's resource name; Azure uses the vault URL.
Neither provider requires a separate `region` value. Keep `endpoint` empty for
normal deployments. Explicit overrides must be HTTPS origins and must be listed
in the server's startup `security.trusted-kms-endpoints` configuration when used
through `/encryption/gen-meta`.

## Google Cloud KMS

Use a symmetric `ENCRYPT_DECRYPT` CryptoKey, not a CryptoKeyVersion. The engine
uses its primary version for new wraps; Google selects the original version
when decrypting stored ciphertext. Existing externally wrapped 32-byte master
keys with an empty encryption context remain readable.

The runtime identity needs `cloudkms.cryptoKeyVersions.useToEncrypt` and
`cloudkms.cryptoKeyVersions.useToDecrypt`, for example through
`roles/cloudkms.cryptoKeyEncrypterDecrypter` on the key. Authentication uses the
existing Application Default Credentials chain: `GOOGLE_APPLICATION_CREDENTIALS`,
the local ADC file, or the GCE/GKE metadata service. This change does not add
external-account federation beyond what the existing token provider supports.

A nonempty `encryption_context` is encoded as a JSON object with sorted keys,
then base64-encoded as Cloud KMS `additionalAuthenticatedData`. The same context
must be retained with the ciphertext; it is authenticated, not secret. Legacy
ciphertext created without authenticated data must use an empty context.

## Azure Key Vault

Use an RSA or RSA-HSM key in public Azure Key Vault. The engine uses
`RSA-OAEP-256`; AES-only keys, Managed HSM endpoints and sovereign-cloud vaults
are not part of this adapter. The identity must be authorized in the vault's
tenant for `keys/wrapKey` and `keys/unwrapKey`. Versionless key URLs additionally
need `keys/get` to resolve the version before wrapping. A versioned key URL
(`.../keys/customer-key/<version>`) avoids that lookup and pins new wraps.

Authentication uses the Azure SDK credential chain, including AKS workload
identity (`AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_FEDERATED_TOKEN_FILE`),
service-principal environment credentials, managed identity and Azure CLI.
The SDK refreshes credentials, including rereading projected workload tokens.

The Azure ciphertext is an opaque, versioned envelope containing the exact key
version returned by Key Vault and the wrapped bytes. Keep it intact. Recovery
uses that saved version even if a versionless configured key now resolves to a
new version. Unknown envelope formats and mismatched vaults, keys or pinned
versions are rejected before credentials are requested. Nonempty
`encryption_context` is rejected because RSA key wrapping does not support AAD.

## Key lifecycle and validation

Keep old cloud key versions available while any live metadata, snapshot or
backup still references them. Rotating the cloud key does not rewrite existing
master-key ciphertext; the CMEK switch workflow performs rewrapping. Existing
DEK rotation continues to use the current CSE master key.

Permission revocation, disabled/deleted keys, malformed responses and timeouts
fail key loading and metadata generation. This change retains the existing
key-cache and health-check semantics: revoking cloud permissions does not erase
plaintext keys already cached by a running process.

Provider protocol, Azure version recovery and validation tests use local mocks:

```sh
cargo test -p azure -p gcp --lib kms::
cargo test -p cloud_encryption --lib
cargo test -p security --lib test_trusted_kms_endpoints
```

Opt-in tests exercise creation, recovery, switching to a second CMEK, and reading
existing encrypted data against real services. Supply JSON `MasterKeyConfig`
values using `vendor`, `key-id` and optionally `endpoint`/`encryption-context` in
`CSE_TEST_GCP_CMEK_CONFIG` and `CSE_TEST_GCP_REWRAP_CONFIG`, or the corresponding
`CSE_TEST_AZURE_CMEK_CONFIG` and `CSE_TEST_AZURE_REWRAP_CONFIG`. The source and
destination must name different authorized keys; credentials remain external.
Then run the applicable test:

```sh
cargo test -p cloud_encryption --test test_vendor test_gcp_cmek_lifecycle -- --ignored
cargo test -p cloud_encryption --test test_vendor test_azure_cmek_lifecycle -- --ignored
```
