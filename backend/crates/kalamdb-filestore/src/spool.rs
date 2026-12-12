//! Scratch space for replaying a single flush snapshot. Large scopes spill to
//! an anonymous file, which is released on success, cancellation or error.

use std::io::{BufReader, BufWriter, Read, Seek, Write};

/// Reader over a finished flush spool.
pub type FlushSpoolReader = BufReader<SpooledTempFile>;

use tempfile::{spooled_tempfile, SpooledTempFile};

use crate::{FilestoreError, Result};

pub struct FlushSpool(BufWriter<SpooledTempFile>);

impl Default for FlushSpool {
    fn default() -> Self {
        Self(BufWriter::new(spooled_tempfile(4 * 1024 * 1024)))
    }
}

impl FlushSpool {
    pub fn push(&mut self, value: &[u8]) -> Result<()> {
        let len = u32::try_from(value.len())
            .map_err(|_| FilestoreError::Format("oversized flush record".into()))?;
        self.0.write_all(&len.to_le_bytes())?;
        self.0.write_all(value)?;
        Ok(())
    }

    pub fn into_reader(self) -> Result<FlushSpoolReader> {
        let mut file = self.0.into_inner().map_err(|err| err.into_error())?;
        file.rewind()?;
        Ok(BufReader::new(file))
    }

    pub fn read_record(reader: &mut impl Read, value: &mut Vec<u8>) -> Result<()> {
        let mut len = [0; 4];
        reader.read_exact(&mut len)?;
        value.resize(u32::from_le_bytes(len) as usize, 0);
        reader.read_exact(value)?;
        Ok(())
    }
}
