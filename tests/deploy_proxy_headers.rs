//! The room quota trusts the rightmost `X-Forwarded-For` entry only because
//! the local Apache appends it. That append depends on `ProxyAddHeaders` in
//! each proxy vhost in `deploy/` staying On: with it Off, Apache still
//! forwards a client's own header, so the client picks its quota key.

use std::path::PathBuf;

/// Directive and container names and On/Off values are case-insensitive
/// in Apache.
fn tokens(line: &str) -> Vec<String> {
    line.split_whitespace()
        .map(str::to_ascii_lowercase)
        .collect()
}

#[test]
fn every_proxy_vhost_sets_proxy_add_headers_on_so_apache_appends_the_client_address() {
    let deploy = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("deploy");
    let mut configs: Vec<PathBuf> = std::fs::read_dir(&deploy)
        .unwrap_or_else(|e| panic!("read {}: {e}", deploy.display()))
        .map(|entry| entry.expect("deploy entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "conf"))
        .collect();
    configs.sort();
    assert!(!configs.is_empty(), "no Apache configs under deploy/");

    let mut proxy_vhosts = Vec::new();
    for config in &configs {
        let text = std::fs::read_to_string(config)
            .unwrap_or_else(|e| panic!("read {}: {e}", config.display()));
        let name = config.file_name().unwrap().to_string_lossy();
        let mut block: Option<Vec<String>> = None;
        for line in text.lines() {
            let trimmed = line.trim().to_ascii_lowercase();
            if trimmed.starts_with("<virtualhost") {
                block = Some(Vec::new());
            }
            if let Some(lines) = &mut block {
                lines.push(line.to_string());
            }
            if trimmed.starts_with("</virtualhost") {
                let lines = block.take().expect("closing an open VirtualHost");
                let proxies = lines.iter().any(|line| {
                    tokens(line)
                        .first()
                        .is_some_and(|first| first == "proxypass")
                });
                if proxies {
                    proxy_vhosts.push((name.to_string(), lines));
                }
            }
        }
        assert!(block.is_none(), "{name}: unclosed VirtualHost block");
        assert!(
            !text
                .lines()
                .any(|line| tokens(line) == ["proxyaddheaders", "off"]),
            "{name} sets ProxyAddHeaders Off"
        );
    }

    assert!(
        !proxy_vhosts.is_empty(),
        "no deploy/ VirtualHost uses ProxyPass, so this test would pass vacuously"
    );
    for (name, lines) in &proxy_vhosts {
        assert!(
            lines
                .iter()
                .any(|line| tokens(line) == ["proxyaddheaders", "on"]),
            "{name} proxies without an explicit `ProxyAddHeaders On` in the \
             same VirtualHost, so Apache relies on the mod_proxy default to \
             append the client address the room quota keys on"
        );
    }
}
