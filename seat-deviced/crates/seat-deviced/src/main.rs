// SPDX-License-Identifier: GPL-3.0-only
fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let mut args = std::env::args_os().skip(1);
    let mut path = None;
    #[cfg(feature = "test-support")]
    let mut fixture = None;
    while let Some(flag) = args.next() {
        let value = args
            .next()
            .map(std::path::PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or_else(|| std::io::Error::other("option requires an absolute path"))?;
        if flag == "--control-socket" && path.is_none() {
            path = Some(value);
            continue;
        }
        #[cfg(feature = "test-support")]
        if flag == "--fixture-root" && fixture.is_none() {
            fixture = Some(value);
            continue;
        }
        return Err(std::io::Error::other(
            "unknown or repeated option; expected --control-socket ABSOLUTE_PATH",
        ));
    }
    let path = path.unwrap_or_else(|| "/run/seat-deviced/control.sock".into());
    #[cfg(feature = "test-support")]
    if let Some(root) = fixture {
        return seat_deviced::run_fixture(&path, &root);
    }
    seat_deviced::run(&path)
}
