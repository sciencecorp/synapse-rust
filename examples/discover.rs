//! Lists the devices that announce themselves on the local network.
//!
//!     cargo run --example discover

use std::time::Duration;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    println!("listening for 5 seconds...");
    let devices = synapse::discover(Duration::from_secs(5)).await?;
    if devices.is_empty() {
        println!("no devices found");
    }
    for device in devices {
        println!(
            "{}  {}  {}  {}",
            device.uri(),
            device.name,
            device.serial,
            device.capability
        );
    }
    Ok(())
}
