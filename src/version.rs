//! Helpers for the version numbers a device reports in `DeviceInfo`.

use crate::SYNAPSE_API_VERSION;

/// Decodes `DeviceInfo.synapse_version` into `"major.minor.patch"`.
///
/// Encoding: bits `[31:24]` major, `[23:16]` minor, `[15:0]` patch.
pub fn decode_synapse_version(v: u32) -> String {
    format!("{}.{}.{}", (v >> 24) & 0xff, (v >> 16) & 0xff, v & 0xffff)
}

/// Inverse of [`decode_synapse_version`]: `"2.6.1"` to the `u32` a device
/// reports. `None` if `version` is not three numbers that fit the encoding.
pub fn encode_synapse_version(version: &str) -> Option<u32> {
    let mut parts = version.trim().split('.');
    let major: u8 = parts.next()?.parse().ok()?;
    let minor: u8 = parts.next()?.parse().ok()?;
    let patch: u16 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((u32::from(major) << 24) | (u32::from(minor) << 16) | u32::from(patch))
}

/// Decodes `DeviceInfo.firmware_version` into e.g. `"2.5.0"`.
///
/// Encoding: bits `[31:24]` device (1 = SciFi1, 2 = SciFi2), then major,
/// minor and patch, one byte each. Older firmware put a git hash in this
/// field; anything without a known device byte is shown as that hex hash.
pub fn decode_firmware_version(v: u32) -> String {
    if !matches!((v >> 24) & 0xff, 1 | 2) {
        return format!("{v:x}");
    }
    format!("{}.{}.{}", (v >> 16) & 0xff, (v >> 8) & 0xff, v & 0xff)
}

/// True when a device reports an older Synapse API than this crate was
/// generated from.
///
/// `0` means the device did not report a version (the simulator, for one) and
/// is not flagged.
pub fn api_outdated(device_version: u32) -> bool {
    let ours = encode_synapse_version(SYNAPSE_API_VERSION).unwrap_or(0);
    device_version > 0 && device_version < ours
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synapse_version_round_trips() {
        let v = (2 << 24) | (6 << 16) | 1;
        assert_eq!(decode_synapse_version(v), "2.6.1");
        assert_eq!(encode_synapse_version("2.6.1"), Some(v));
        assert_eq!(decode_synapse_version(0xffff_ffff), "255.255.65535");
        assert_eq!(encode_synapse_version("255.255.65535"), Some(0xffff_ffff));
    }

    #[test]
    fn malformed_versions_do_not_encode() {
        for bad in ["", "2.6", "2.6.1.0", "a.b.c", "256.0.0", "1.0.65536"] {
            assert_eq!(encode_synapse_version(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn firmware_version_decodes_or_falls_back_to_hash() {
        assert_eq!(decode_firmware_version(0x02_02_05_00), "2.5.0");
        assert_eq!(decode_firmware_version(0x01_00_09_03), "0.9.3");
        assert_eq!(decode_firmware_version(0xdead_beef), "deadbeef");
    }

    #[test]
    fn outdated_only_when_older_and_reported() {
        let ours = encode_synapse_version(SYNAPSE_API_VERSION).unwrap();
        assert!(!api_outdated(0));
        assert!(!api_outdated(ours));
        assert!(!api_outdated(ours + 1));
        assert!(api_outdated(ours - 1));
    }
}
