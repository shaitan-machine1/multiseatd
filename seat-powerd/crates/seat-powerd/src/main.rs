// SPDX-License-Identifier: GPL-3.0-only
use clap::Parser;
use std::{path::PathBuf, time::Duration};
#[derive(Parser)]
#[command(about = "Native power, inhibitor and kernel-backlight server")]
struct Args {
    #[arg(long)]
    bus_address: Option<String>,
    #[arg(long, default_value = "/run/seat-powerd/control.sock")]
    control_socket: PathBuf,
    /// Disposable recording fixtures only; requires explicit private bus.
    #[arg(long)]
    fixture: Option<PathBuf>,
    #[arg(long, default_value_t = 5000)]
    inhibit_delay_ms: u64,
    #[arg(long,default_value="kernel-default",value_parser=["kernel-default","s2idle","deep"])]
    sleep_mode: String,
    #[arg(long, default_value="ignore", value_parser=["ignore","suspend","poweroff","reboot"])]
    power_key: String,
    #[arg(long, default_value="ignore", value_parser=["ignore","suspend","poweroff","reboot"])]
    sleep_key: String,
    #[arg(long, default_value="ignore", value_parser=["ignore","suspend","poweroff","reboot"])]
    lid: String,
}
fn action(value: &str) -> seat_powerd::hardware::Action {
    use seat_powerd::hardware::Action;
    match value {
        "suspend" => Action::Suspend,
        "poweroff" => Action::PowerOff,
        "reboot" => Action::Reboot,
        _ => Action::Ignore,
    }
}
fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let mode = match args.sleep_mode.as_str() {
        "deep" => seat_powerd::linux::SleepMode::Deep,
        "s2idle" => seat_powerd::linux::SleepMode::S2idle,
        _ => seat_powerd::linux::SleepMode::KernelDefault,
    };
    seat_powerd::run(seat_powerd::Config {
        address: args.bus_address,
        control: args.control_socket,
        fixture: args.fixture,
        delay: Duration::from_millis(args.inhibit_delay_ms),
        sleep_mode: mode,
        policy: seat_powerd::hardware::Policy {
            power: action(&args.power_key),
            sleep: action(&args.sleep_key),
            lid: action(&args.lid),
        },
    })
}
