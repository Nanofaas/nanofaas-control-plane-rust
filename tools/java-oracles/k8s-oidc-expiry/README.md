# Original OIDC expiration classifier

Four synthetic observations call original Fabric8 8.0.0
`OpenIDConnectionUtils.idTokenExpired(Config)` with an oidc auth-provider.
The runner reuses the 17 exact JAR hashes and sanitized Java environment of
`k8s-exec-outcomes`. No modified original code, `.local` dependency, network,
real credential or token verification service is involved.

```sh
python3 tools/java-oracles/k8s-oidc-expiry/run.py \
  --jdk /path/to/jdk25 --jar-dir /path/to/pinned-jars \
  --output /tmp/new-oidc-expiry-replay
```

Multiple JAR directories are accepted. Root reproduced all four results twice:

| Payload | Java expired | Expected at the 2026-12-04 observation |
|---|---|---|
| `{"exp":1893456000}` | false | false |
| `{"exp":4102444800}` | true | false |
| `{"exp":1893456000,"x":"?"}` | true | false |
| `{"exp":946684800}` | true | true |

The third encoded payload contains `_`. Java uses the standard Base64 decoder
instead of the URL decoder. The second exp deserializes outside Integer range,
but Java casts it to Integer. Both exceptions are caught and classified expired.
[RFC 7519](https://www.rfc-editor.org/rfc/rfc7519.html) specifies Base64URL
encoding and NumericDate; it does not restrict exp to signed 32-bit seconds.

The fixtures deliberately have dummy signatures: this method only classifies
expiry to decide whether to refresh outgoing credentials. These are not proofs
of signature acceptance or Kubernetes authorization. No discovery, exchange,
persistence, ten-second exact boundary or full OIDC integration is tested.
The runner rejects clocks outside the fixture lifetime (2000 through 2029),
rather than silently treating a future genuinely expired token as a failure.
