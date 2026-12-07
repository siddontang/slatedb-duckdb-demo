//! The one table the demo stores in SlateDB, and its decoder to columns.
//!
//! SlateDB stores opaque bytes, so the application owns this mapping. The
//! exporter calls `decode` on every row it converts.
//!
//! - key:   b"o" + order_id (u64, big endian), so keys sort by order_id
//! - value: customer_id u32 | region u32 | amount_cents i64 | ts_ms i64,
//!   all little endian, 24 bytes

use anyhow::{bail, Result};

pub const REGIONS: [&str; 8] = [
    "apac", "brazil", "canada", "emea", "india", "japan", "mexico", "us",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub order_id: u64,
    pub customer_id: u32,
    pub region: u32,
    pub amount_cents: i64,
    pub ts_ms: i64,
}

pub fn key(order_id: u64) -> [u8; 9] {
    let mut k = [0u8; 9];
    k[0] = b'o';
    k[1..].copy_from_slice(&order_id.to_be_bytes());
    k
}

pub fn decode_key(key: &[u8]) -> Result<u64> {
    if key.len() != 9 || key[0] != b'o' {
        bail!("not an order key: {key:?}");
    }
    Ok(u64::from_be_bytes(key[1..].try_into().unwrap()))
}

pub fn value(o: &Order) -> [u8; 24] {
    let mut v = [0u8; 24];
    v[0..4].copy_from_slice(&o.customer_id.to_le_bytes());
    v[4..8].copy_from_slice(&o.region.to_le_bytes());
    v[8..16].copy_from_slice(&o.amount_cents.to_le_bytes());
    v[16..24].copy_from_slice(&o.ts_ms.to_le_bytes());
    v
}

pub fn decode(key: &[u8], value: &[u8]) -> Result<Order> {
    if value.len() != 24 {
        bail!("order value has {} bytes, want 24", value.len());
    }
    let order = Order {
        order_id: decode_key(key)?,
        customer_id: u32::from_le_bytes(value[0..4].try_into().unwrap()),
        region: u32::from_le_bytes(value[4..8].try_into().unwrap()),
        amount_cents: i64::from_le_bytes(value[8..16].try_into().unwrap()),
        ts_ms: i64::from_le_bytes(value[16..24].try_into().unwrap()),
    };
    if order.region as usize >= REGIONS.len() {
        bail!("order {} has region {}", order.order_id, order.region);
    }
    Ok(order)
}
