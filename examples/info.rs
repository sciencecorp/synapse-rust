//! Prints what a device says about itself.
//!
//!     cargo run --example info -- 10.0.0.5

use synapse::version::{decode_firmware_version, decode_synapse_version};
use synapse::{Device, DeviceOptions};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let uri = std::env::args().nth(1).ok_or("usage: info <host[:port]>")?;
    let device = Device::new(&uri, DeviceOptions::default())?;
    let info = device.info().await?;

    println!("name:      {}", info.name);
    println!("serial:    {}", info.serial);
    println!(
        "synapse:   {}",
        decode_synapse_version(info.synapse_version)
    );
    println!(
        "firmware:  {}",
        decode_firmware_version(info.firmware_version)
    );
    if synapse::version::api_outdated(info.synapse_version) {
        println!(
            "           older than this client's {}; some calls may not work",
            synapse::SYNAPSE_API_VERSION
        );
    }
    if let Some(status) = &info.status {
        println!("state:     {}", status.state().as_str_name());
    }
    for peripheral in &info.peripherals {
        println!(
            "peripheral {}: {} ({})",
            peripheral.peripheral_id, peripheral.name, peripheral.vendor
        );
    }
    Ok(())
}
