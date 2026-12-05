use nanofaas_containerd_transport_probe::{ImageUserError, resolve_image_user};

const PASSWD: &str = "root:x:0:0:root:/root:/bin/sh\napp:x:1000:1001::/app:/bin/sh\n";
const GROUP: &str = "root:x:0:\nprimary:x:1001:app\nstaff:x:1002:app\nvideo:x:1003:other,app\n";

#[test]
fn uses_numeric_credentials_from_image_accounts() {
    let named = resolve_image_user(Some("app"), PASSWD, GROUP).unwrap();
    assert_eq!((named.uid, named.gid), (1000, 1001));
    assert_eq!(named.additional_gids, [1002, 1003]);
    assert_eq!(
        resolve_image_user(Some("1000"), PASSWD, GROUP).unwrap(),
        named
    );

    for user in ["app:staff", "1000:staff", "app:1002"] {
        let explicit = resolve_image_user(Some(user), PASSWD, GROUP).unwrap();
        assert_eq!((explicit.uid, explicit.gid), (1000, 1002));
        assert!(explicit.additional_gids.is_empty());
    }
    let numeric = resolve_image_user(Some("2123:2345"), "", "").unwrap();
    assert_eq!((numeric.uid, numeric.gid), (2123, 2345));
    let unmapped = resolve_image_user(Some("2123"), "", "").unwrap();
    assert_eq!((unmapped.uid, unmapped.gid), (2123, 0));
}

#[test]
fn unknown_or_invalid_explicit_user_never_becomes_root() {
    assert_eq!(
        resolve_image_user(Some("missing"), PASSWD, GROUP),
        Err(ImageUserError::UnknownUser)
    );
    assert_eq!(
        resolve_image_user(Some("app:missing"), PASSWD, GROUP),
        Err(ImageUserError::UnknownGroup)
    );
    for user in ["app:", "app:staff:other", "4294967295", "  "] {
        assert_eq!(
            resolve_image_user(Some(user), PASSWD, GROUP),
            Err(ImageUserError::InvalidIdentity)
        );
    }
    assert_eq!(
        resolve_image_user(Some("app"), "app:x:no-id:1000::/:/bin/sh", ""),
        Err(ImageUserError::InvalidAccounts)
    );
    let implicit = resolve_image_user(None, PASSWD, GROUP).unwrap();
    assert_eq!((implicit.uid, implicit.gid), (0, 0));
    assert!(implicit.additional_gids.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn finds_image_accounts_without_following_symlinks_out_of_rootfs() {
    use std::{fs, io::ErrorKind, os::unix::fs::symlink};

    use nanofaas_containerd_transport_probe::resolve_rootfs_user;

    let fixture = std::env::temp_dir().join(format!("nanofaas-oci-user-{}", std::process::id()));
    let image = fixture.join("image");
    fs::create_dir_all(image.join("etc")).unwrap();
    fs::write(fixture.join("outside"), PASSWD).unwrap();
    fs::write(image.join("etc/group"), GROUP).unwrap();
    symlink(fixture.join("outside"), image.join("etc/passwd")).unwrap();
    let error = resolve_rootfs_user(&image, Some("app"), 4096).unwrap_err();
    assert_eq!(
        error.get_ref().unwrap().downcast_ref::<ImageUserError>(),
        Some(&ImageUserError::UnknownUser)
    );

    fs::remove_file(image.join("etc/passwd")).unwrap();
    symlink("/db/passwd", image.join("etc/passwd")).unwrap();
    fs::create_dir(image.join("db")).unwrap();
    fs::write(image.join("db/passwd"), PASSWD).unwrap();
    assert_eq!(
        resolve_rootfs_user(&image, Some("app"), 4096).unwrap().uid,
        1000
    );
    assert_eq!(
        resolve_rootfs_user(&image, Some("app"), 4)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    fs::remove_dir_all(fixture).unwrap();
}
