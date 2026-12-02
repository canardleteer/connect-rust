use alloc::vec::Vec;

use serde_json_slice::{EncodeError, Write};

pub(crate) enum StagingError {
    Serialize(
        #[cfg_attr(not(any(feature = "json", feature = "streaming")), allow(dead_code))]
        serde_json::Error,
    ),
    WireLimit {
        #[cfg_attr(not(feature = "json"), allow(dead_code))]
        needed: usize,
        #[cfg_attr(not(any(feature = "json", feature = "streaming")), allow(dead_code))]
        limit: usize,
    },
    OutputTooSmall {
        #[cfg_attr(not(feature = "json"), allow(dead_code))]
        needed: usize,
        #[cfg_attr(not(any(feature = "json", feature = "streaming")), allow(dead_code))]
        capacity: usize,
    },
}

pub(crate) struct JsonStaging {
    bytes: Vec<u8>,
    capacity: usize,
    needed: usize,
}

impl JsonStaging {
    pub(crate) fn serialize(
        &mut self,
        value: &(impl serde::Serialize + ?Sized),
    ) -> Result<(), EncodeError> {
        serde_json_slice::to_writer(self, value)
    }

    pub(crate) fn value(&mut self, value: &serde_json::Value) -> Result<(), EncodeError> {
        match value {
            serde_json::Value::Number(number) => {
                // Number's Display preserves the JSON token even if a consumer
                // enables serde_json's arbitrary_precision feature.
                use core::fmt::Write as _;
                write!(self, "{number}")
                    .map_err(|_| serde::ser::Error::custom("could not stage JSON number"))
            }
            serde_json::Value::Array(items) => {
                self.write_all(b"[")?;
                for (index, item) in items.iter().enumerate() {
                    if index != 0 {
                        self.write_all(b",")?;
                    }
                    self.value(item)?;
                }
                self.write_all(b"]")
            }
            serde_json::Value::Object(fields) => {
                self.write_all(b"{")?;
                for (index, (key, value)) in fields.iter().enumerate() {
                    if index != 0 {
                        self.write_all(b",")?;
                    }
                    self.serialize(key)?;
                    self.write_all(b":")?;
                    self.value(value)?;
                }
                self.write_all(b"}")
            }
            scalar => self.serialize(scalar),
        }
    }

    pub(crate) fn encode(
        output: &mut [u8],
        limit: usize,
        serialize: impl FnOnce(&mut Self) -> Result<(), EncodeError>,
    ) -> Result<usize, StagingError> {
        let capacity = output.len();
        let mut staging = Self {
            bytes: Vec::new(),
            capacity: limit.min(capacity),
            needed: 0,
        };
        serialize(&mut staging)
            .map_err(|error| StagingError::Serialize(serde::ser::Error::custom(error)))?;
        let needed = staging.needed;
        if needed > limit {
            return Err(StagingError::WireLimit { needed, limit });
        }
        let destination = output
            .get_mut(..needed)
            .ok_or(StagingError::OutputTooSmall { needed, capacity })?;
        destination.copy_from_slice(&staging.bytes);
        Ok(needed)
    }
}

impl Write for JsonStaging {
    fn write_all(&mut self, bytes: &[u8]) -> Result<(), EncodeError> {
        self.needed = self
            .needed
            .checked_add(bytes.len())
            .ok_or(EncodeError::BufferFull)?;
        // Keep counting after the message outgrows the staging budget.
        if self.needed > self.capacity {
            return Ok(());
        }
        if self.needed > self.bytes.capacity() {
            let new_capacity = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(self.needed)
                .min(self.capacity);
            self.bytes
                .try_reserve_exact(new_capacity - self.bytes.len())
                .map_err(|_| serde::ser::Error::custom("could not allocate JSON staging"))?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}

impl core::fmt::Write for JsonStaging {
    fn write_str(&mut self, text: &str) -> core::fmt::Result {
        self.write_all(text.as_bytes())
            .map_err(|_| core::fmt::Error)
    }
}
