//! Lists a device's taps, or prints the broadband frames one of them carries.
//!
//!     cargo run --example tap -- 10.0.0.5
//!     cargo run --example tap -- 10.0.0.5 broadband_source_1

use std::time::Duration;

use prost::Message;
use synapse::{Device, DeviceOptions, Tap};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let uri = args.next().ok_or("usage: tap <host[:port]> [tap name]")?;
    let device = Device::new(&uri, DeviceOptions::default())?;

    let Some(name) = args.next() else {
        for tap in device.list_taps().await? {
            println!("{}  {}  {}", tap.name, tap.message_type, tap.endpoint);
        }
        return Ok(());
    };

    let mut tap = Tap::connect(&device, &name).await?;
    println!("connected to {} ({})", tap.name(), tap.message_type());
    loop {
        let Some(bytes) = tap.read(Duration::from_secs(1)).await? else {
            println!("no data in the last second; is the device running?");
            continue;
        };
        if tap.message_type() == "synapse.BroadbandFrame" {
            let frame = synapse::api::BroadbandFrame::decode(bytes)?;
            println!(
                "frame {}: {} channels at {} Hz",
                frame.sequence_number,
                frame.frame_data.len(),
                frame.sample_rate_hz
            );
        } else {
            println!("{} bytes", bytes.len());
        }
    }
}
