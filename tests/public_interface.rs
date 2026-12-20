use nvidia_key_proxy::{build_routes, AppState, Config};
use std::process::Command;

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_nvidia-key-proxy"));
    cmd.env_clear()
        .env("NVIDIA_CONFIG_PATH", "missing-file-for-cli-test.toml");
    cmd
}

#[test]
fn help_and_version_work_before_configuration() {
    for (flag, expected) in [
        ("--help", "--validate"),
        ("-h", "--check-config"),
        ("--version", env!("CARGO_PKG_VERSION")),
    ] {
        let result = cli().arg(flag).output().unwrap();
        assert!(result.status.success(), "failed {flag}");
        assert!(String::from_utf8_lossy(&result.stdout).contains(expected));
    }
    assert_eq!(
        cli().arg("--probe").output().unwrap().status.code(),
        Some(2)
    );
    assert!(!cli().arg("--validate").output().unwrap().status.success());
}

#[test]
fn validate_checks_the_sample_without_contacting_upstream() {
    let key = "nvapi-single-local-credential";
    let result = cli()
        .arg("--validate")
        .env("NVIDIA_CONFIG_PATH", "config.toml.example")
        .env("NVIDIA_KEYS", key)
        .env("NVIDIA_ALLOW_LOCAL_BASE_URL", "true")
        .env("NVIDIA_BASE_URL", "http://127.0.0.1:1")
        .output()
        .unwrap();
    assert!(result.status.success());
    assert!(!String::from_utf8_lossy(&result.stdout).contains(key));
    assert!(!String::from_utf8_lossy(&result.stderr).contains(key));
    let cfg: Config = toml::from_str(include_str!("../config.toml.example")).unwrap();
    assert!(cfg.keys.is_empty());
}

#[tokio::test]
async fn admin_never_echoes_submitted_credentials() {
    let mut c: Config = toml::from_str("").unwrap();
    c.keys = vec!["nvapi-existing-key-value".to_owned()];
    c.auth.admin_token = "admin-local-only".to_owned();
    let state = AppState::new(c);
    let keys = [
        "nvapi-added-key-value",
        "nvapi-existing-key-value",
        "dummy-rejected-credential",
    ];
    let resp = warp::test::request()
        .method("POST")
        .path("/admin/keys")
        .header("authorization", "Bearer admin-local-only")
        .json(&keys)
        .reply(&build_routes(&state))
        .await;
    assert_eq!(resp.status(), 200);
    let text = std::str::from_utf8(resp.body()).unwrap();
    for key in keys {
        assert!(!text.contains(key), "POST must mask all three result lists");
    }
    let json: serde_json::Value = serde_json::from_str(text).unwrap();
    for field in ["added", "already_present", "invalid"] {
        assert_eq!(json[field].as_array().unwrap().len(), 1);
    }
}

#[test]
fn failure_log_details_are_opt_in() {
    // Run the writer in its own process. Other tests never share this path or environment.
    if std::env::var_os("NVIDIA_LOG_TEST_CHILD").is_some() {
        nvidia_key_proxy::failure_log::write_failure(
            "POST",
            "/v1/chat/completions",
            "http://127.0.0.1",
            "demo",
            "local-long-credential",
            Some(400),
            "upstream_4xx",
            "private-detail",
            "private-excerpt",
            "private-summary",
            0,
            None,
            1,
            "id-123",
            None,
        );
        nvidia_key_proxy::failure_log::shutdown();
        return;
    }
    for enabled in [false, true] {
        let dir =
            std::env::temp_dir().join(format!("nv-log-test-{}-{enabled}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.env_clear()
            .env("NVIDIA_LOG_TEST_CHILD", "1")
            .current_dir(&dir)
            .args(["--exact", "failure_log_details_are_opt_in"]);
        if enabled {
            cmd.env("FAILURE_LOG_INCLUDE_DETAILS", "1");
        }
        assert!(cmd.output().unwrap().status.success());
        let file = dir.join("failure.log");
        let log = std::fs::read_to_string(&file).unwrap();
        std::fs::remove_file(file).unwrap();
        std::fs::remove_dir(dir).unwrap();
        assert!(log.contains("id-123"));
        assert!(!log.contains("local-long-credential"));
        for sentinel in ["private-detail", "private-excerpt", "private-summary"] {
            assert_eq!(log.contains(sentinel), enabled);
        }
    }
}

#[test]
fn reject_common_configuration_mistakes() {
    for source in [
        "request_timout_seconds=1",
        "[health_check]\nrequest_timeout_seconds=1",
        "[auth]\nenbaled=true",
        "[retry]\nmax_retry=7",
    ] {
        assert!(toml::from_str::<Config>(source).is_err(), "{source}");
    }
    let mut cfg: Config = toml::from_str("keys=['        ']").unwrap();
    assert!(cfg.validate().is_err());
    cfg.keys = vec!["local-credentials".into()];
    for url in [
        "https://integrate.api.nvidia.com/v1/",
        "https://integrate.api.nvidia.com/v1/chat/completions",
        "https://secret@api.invalid",
        "https://",
    ] {
        cfg.base_url = url.into();
        assert!(cfg.validate().is_err(), "{url}");
    }
}

#[test]
fn rotation_limits_only_managed_archives() {
    use std::fs;
    if std::env::var_os("NVIDIA_ROTATION_CHILD").is_some() {
        for i in 0..12 {
            nvidia_key_proxy::failure_log::write_failure(
                "POST",
                "/v1/chat/completions",
                "http://127.0.0.1",
                "demo",
                "local-only",
                Some(503),
                "upstream_5xx",
                "",
                "",
                "",
                0,
                None,
                i,
                &format!("request-{i}"),
                None,
            );
        }
        nvidia_key_proxy::failure_log::shutdown();
        return;
    }
    let dir = std::env::temp_dir().join(format!("nv-roll-test-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    for name in [
        "failure.log.1234",
        "failure.log.archive-notes",
        "other.log.archive-00000000000000000000",
    ] {
        fs::write(dir.join(name), "keep").unwrap();
    }
    let run = |limit: &str| {
        assert!(Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("NVIDIA_ROTATION_CHILD", "1")
            .env("FAILURE_LOG_MAX_BYTES", "1")
            .env("FAILURE_LOG_MAX_ARCHIVES", limit)
            .current_dir(&dir)
            .args(["--exact", "rotation_limits_only_managed_archives"])
            .status()
            .unwrap()
            .success());
        fs::read_dir(&dir).unwrap().count()
    };
    let count = run("0");
    let retained = run("3");
    let mut contents = fs::read_dir(&dir)
        .unwrap()
        .map(|f| fs::read_to_string(f.unwrap().path()).unwrap())
        .collect::<Vec<_>>();
    assert!(fs::read_to_string(dir.join("failure.log"))
        .unwrap()
        .contains("request-11"));
    fs::remove_dir_all(dir).unwrap();
    assert_eq!(count, 15);
    assert_eq!(retained, 7);
    contents.retain(|s| s != "keep");
    assert_eq!(contents.len(), 4);
    for i in 8..12 {
        assert!(contents
            .iter()
            .any(|line| line.contains(&format!("request-{i}"))));
    }
}
