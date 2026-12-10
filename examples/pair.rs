//! Pairs this computer with a device. Someone has to approve on its screen.
//!
//!     cargo run --example pair -- 10.0.0.5 [label]

use synapse::{Device, DeviceOptions};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let uri = args.next().ok_or("usage: pair <host[:port]> [label]")?;
    let label = args.next().unwrap_or_else(|| "synapse-rust example".into());

    let device = Device::new(&uri, DeviceOptions::default())?;
    device
        .pair(&label, |challenge| {
            println!("Pairing code: {}", challenge.code);
            println!(
                "If the device shows the same code, tap Allow. Expires in {} seconds.",
                challenge.expires_in_sec
            );
        })
        .await?;
    println!(
        "Paired. Token saved to {}",
        synapse::auth::env_file_path().display()
    );

    // Paired calls now go through.
    for app in device.list_apps().await? {
        println!("app: {} {}", app.name, app.version);
    }
    Ok(())
}
