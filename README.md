# synapse-rust

Rust client library for [Synapse](https://science.xyz/technologies/synapse) devices. More information about the API can be found in the [docs](https://science.xyz/docs/d/synapse/index).

## Usage

Add the crate to your project. The package is named `science-synapse` and is imported as `synapse`:

```toml
[dependencies]
science-synapse = { git = "https://github.com/sciencecorp/synapse-rust", tag = "v1.0.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use synapse::api::{BroadbandSourceConfig, DiskWriterConfig};
use synapse::{Config, Device, DeviceOptions, Node};

#[tokio::main]
async fn main() -> synapse::Result<()> {
    let device = Device::new("10.0.0.5", DeviceOptions::default())?; // or "host:port"
    let info = device.info().await?;
    println!("{} ({})", info.name, info.serial);

    let mut config = Config::new();
    let source = config.add(Node::broadband_source(BroadbandSourceConfig {
        peripheral_id: 100,
        sample_rate_hz: 30_000,
        bit_width: 12,
        gain: 20.0,
        ..Default::default()
    }))?;
    let writer = config.add(Node::disk_writer(DiskWriterConfig {
        filename: "recording".into(),
        ..Default::default()
    }))?;
    config.connect(source, writer)?;

    device.configure(&config).await?;
    device.start().await?;
    device.stop().await?;
    Ok(())
}
```

`configure`, `start` and `stop` fail with `Error::Device` when the device answers with a status other than OK. A call that does not get through at all is `Error::Rpc`.

`Device` also wraps queries, settings, logs, apps (`deploy` installs a `.deb`), files and pairing. Every call in the Synapse API is available on `device.rpc()`, the generated gRPC client, and the generated messages are in `synapse::api`.

Building a `Device` does not touch the network; the first call connects. Set `DeviceOptions::timeout` to limit how long a call that returns a single answer may take.

## Pairing

A device that requires pairing refuses most calls until the client holds a token. `pair` asks for one; the device shows a code for someone to approve on its screen.

```rust
let token = device
    .pair("me@my-laptop", |challenge| {
        println!("Check the device shows {}, then tap Allow", challenge.code);
    })
    .await?;
```

The token is saved per device serial in `~/.scifi-env` (or the file named by `SCIFI_ENV_FILE`), the same file `synapsectl pair` writes. From then on a `Device` finds its token there by itself, so a device paired with either tool works with both. To supply a token yourself, set `DeviceOptions::token`.

`device.unpair()` revokes the token on the device and forgets it locally. `request_auth` gives the raw event stream for clients that want to run the exchange themselves, and `synapse::auth` reads and writes the token file.

## Finding devices

Devices announce themselves on the local network about once a second.

```rust
for device in synapse::discover(std::time::Duration::from_secs(5)).await? {
    println!("{} at {}", device.name, device.uri());
}
```

`Discovery` reports each device as it is heard instead of waiting for the full time.

## Files

Recordings and other files under the device's data root are read and written over the same connection, and under the same pairing token, as everything else.

```rust
use synapse::{DownloadOptions, Stamp};

for file in device.list_files("", true).await? {
    println!("{} {} bytes", file.path, file.size_bytes);

    let options = DownloadOptions { stamp: Some(Stamp::from(&file)), ..Default::default() };
    device.download_file(&file.path, format!("data/{}", file.path), options).await?;
}

device.upload_file("model.bin", "models/model.bin", |sent, total| {}).await?;
device.delete_file("models/old.bin", false).await?;
```

A download lands in `<name>.partial` and is renamed into place only once complete. An interrupted download is continued by the next attempt; with a `stamp`, only if the file on the device has not changed since.

## Taps

A running signal chain exposes taps: ZeroMQ endpoints that carry a node's output as serialised protobuf messages.

```rust
use prost::Message;
use synapse::Tap;

for tap in device.list_taps().await? {
    println!("{} carries {}", tap.name, tap.message_type);
}

let mut tap = Tap::connect(&device, "broadband_source_1").await?;
while let Some(bytes) = tap.read(std::time::Duration::from_secs(1)).await? {
    let frame = synapse::api::BroadbandFrame::decode(bytes).expect("a BroadbandFrame");
    println!("{}: {} channels", frame.sequence_number, frame.frame_data.len());
}
```

Consumer taps, such as an optical stimulation node's input, take messages with `tap.send`.

Taps use the pure-Rust [`zeromq`](https://crates.io/crates/zeromq) crate, so there is no libzmq to install. To leave them out, disable the default `tap` feature.

## Examples

```
cargo run --example info -- 10.0.0.5
cargo run --example discover
cargo run --example pair -- 10.0.0.5
cargo run --example tap -- 10.0.0.5 broadband_source_1
```

## Development

```
git submodule update --init
cargo build
cargo test
```

The tests run against an in-process fake device and need no hardware.

The code under `src/api` is generated from the `synapse-api` submodule and checked in, so building needs neither the submodule nor `protoc`. To regenerate it after updating the submodule:

```
./scripts/generate.sh
```

`synapse::SYNAPSE_API_VERSION` is the version of the API the code was generated from.

Before sending a change:

```
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
```
