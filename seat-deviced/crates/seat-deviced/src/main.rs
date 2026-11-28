// SPDX-License-Identifier: GPL-3.0-only
fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let mut args = std::env::args_os().skip(1);
    let path = match args.next() {
        None => std::path::PathBuf::from("/run/seat-deviced/control.sock"),
        Some(flag) if flag == "--control-socket" => args
            .next()
            .map(std::path::PathBuf::from)
            .ok_or_else(|| std::io::Error::other("missing socket path"))?,
        _ => {
            return Err(std::io::Error::other(
                "usage: seat-deviced [--control-socket ABSOLUTE_PATH]",
            ));
        }
    };
    if args.next().is_some() || !path.is_absolute() {
        return Err(std::io::Error::other(
            "unexpected arguments or relative socket",
        ));
    }
    seat_deviced::run(&path)
}
