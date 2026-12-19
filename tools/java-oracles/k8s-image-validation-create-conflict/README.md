# Java Kubernetes image validation after a create conflict

The probe runs the original validator, properties and function model from
Java baseline `8a681ff4a83badd28f8350f68f227737e8cb5ce8` with the Fabric8
8.0.0 JDK client on loopback. It checks the returned error and verifies that
the recorded GET and DELETE target the exact name from the POST. There is
no Spring application startup or real Kubernetes workload.
[Java issue #319](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/319)

From the Rust checkout with JDK 25 on PATH and the Java checkout beside it,
set `JAVA_ORACLE_CLASSPATH` to the JARs in the
[Fabric8 probe provenance](../k8s-auth-refresh/provenance.json), Spring Boot
4.2.0 and Jakarta Validation API 3.1.1.

```sh
set -eu
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
java_base=8a681ff4a83badd28f8350f68f227737e8cb5ce8
git -C "$JAVA_REPO" archive "$java_base" \
  platform/libs/common/src/main/java \
  platform/libs/control-plane-spi/src/main/java \
  platform/modules/k8s-deployment-provider/src/main/java \
  | tar -xf - -C "$oracle_dir"
source_path=$(find "$oracle_dir/platform" -path '*/src/main/java' -type d | paste -sd:)
javac -cp "$JAVA_ORACLE_CLASSPATH" -sourcepath "$source_path" -d "$oracle_dir/classes" \
  tools/java-oracles/k8s-image-validation-create-conflict/ImageValidationConflictProbe.java
java -cp "$oracle_dir/classes:$JAVA_ORACLE_CLASSPATH" \
  it.unimib.datai.nanofaas.modules.k8s.imagevalidation.ImageValidationConflictProbe
```

```text
create=201 requests=[POST, GET, DELETE] failure=null
create=409 requests=[POST, DELETE] failure=409
```

In the Rust resource-operation fixture, a failed POST sends no DELETE.
After acknowledged creation, the delete request carries the UID of that
Pod and observation of an unrelated replacement cannot validate its image.

The optional Kubernetes provider runs validation in the owned registration
transaction after duplicate and capacity checks. Catalog publication and
Deployment writes start only after validation succeeds. The existing
transaction serializes the operation. The validator uses the explicit
namespace when configured and the kube client’s namespace otherwise,
matching the Java validator. The `nanofaas.k8s.image-pull-policy` option is
shared with Deployment construction and defaults to `Always` when omitted
or blank. The server chooses a temporary Pod name using `generateName`.
The image-result wait is bounded to 20 seconds. Cleanup is best effort
with UID preconditions and uses the existing Kubernetes client deadlines.
A POST without an acknowledged UID cannot authorize cleanup.

```sh
cargo test --locked --no-default-features --features k8s-deployment-provider \
  -p nanofaas-control-plane --lib registration_rejects_image_validation_conflict
cargo test --locked --no-default-features --features k8s-deployment-provider \
  -p nanofaas-control-plane --lib image_validation
```
