use std::{
    collections::HashSet,
    fs::File,
    io::{BufReader, Cursor, Read, Seek},
    path::{Component, Path},
};

use crate::error::TransferError;
use kalamdb_configs::TableImportLimits;
use zip::ZipArchive;

use crate::table_export::{
    sanitize_filename, TableExportArchiveFile, TableExportArchiveMetadata, TABLE_EXPORT_FORMAT,
    TABLE_EXPORT_METADATA_ENTRY,
};

pub struct TableExportFileData {
    pub metadata: TableExportArchiveFile,
    pub data: Vec<u8>,
}

pub struct TableExportArchive {
    pub metadata: TableExportArchiveMetadata,
    pub files: Vec<TableExportFileData>,
}

/// Reads one committed segment at a time from a table-export ZIP on disk.
pub struct TableExportArchiveReader {
    archive: ZipArchive<BufReader<File>>,
    metadata: TableExportArchiveMetadata,
    next_index: usize,
    remaining: u64,
    limits: TableImportLimits,
}

impl TableExportArchiveReader {
    pub fn open(path: &Path) -> Result<Self, TransferError> {
        Self::open_with_limits(path, TableImportLimits::default())
    }

    pub fn open_with_limits(path: &Path, limits: TableImportLimits) -> Result<Self, TransferError> {
        let file = File::open(path).map_err(|error| {
            TransferError::InvalidOperation(format!(
                "Failed to open import ZIP '{}': {}",
                path.display(),
                error
            ))
        })?;
        let reader = BufReader::with_capacity(crate::TRANSFER_STREAM_BUFFER_BYTES, file);
        let mut archive = ZipArchive::new(reader).map_err(|error| {
            TransferError::InvalidOperation(format!("Invalid import ZIP archive: {}", error))
        })?;
        let (metadata, remaining) = read_export_metadata(&mut archive, limits)?;
        Ok(Self {
            archive,
            metadata,
            next_index: 0,
            remaining,
            limits,
        })
    }

    pub fn metadata(&self) -> &TableExportArchiveMetadata {
        &self.metadata
    }

    pub fn read_next_file(&mut self) -> Result<Option<TableExportFileData>, TransferError> {
        let Some(file) = self.metadata.files.get(self.next_index).cloned() else {
            return Ok(None);
        };
        let data = read_zip_entry(&mut self.archive, &file, self.limits, &mut self.remaining)?;
        self.next_index += 1;
        Ok(Some(TableExportFileData {
            metadata: file,
            data,
        }))
    }
}

pub fn read_table_export_archive(zip_bytes: Vec<u8>) -> Result<TableExportArchive, TransferError> {
    let mut archive = ZipArchive::new(Cursor::new(zip_bytes)).map_err(|error| {
        TransferError::InvalidOperation(format!("Invalid import ZIP archive: {}", error))
    })?;
    let limits = TableImportLimits::default();
    let (metadata, mut remaining) = read_export_metadata(&mut archive, limits)?;
    let mut files = Vec::with_capacity(metadata.files.len());

    for file in &metadata.files {
        let data = read_zip_entry(&mut archive, file, limits, &mut remaining)?;
        files.push(TableExportFileData {
            metadata: file.clone(),
            data,
        });
    }

    Ok(TableExportArchive { metadata, files })
}

pub fn import_segment_filename(import_id: &str, index: usize, source_path: &str) -> String {
    format!("import-{}-{:05}-{}", import_id, index, sanitize_filename(source_path))
}

fn invalid(message: &str) -> TransferError {
    TransferError::InvalidOperation(message.into())
}

fn exceeded(setting: &str, value: impl std::fmt::Display) -> TransferError {
    TransferError::InvalidOperation(format!(
        "Table import exceeds security.table_import.{setting} = {value}"
    ))
}

fn check_entry_size(
    declared: u64,
    expected: u64,
    limits: TableImportLimits,
    remaining: u64,
) -> Result<(), TransferError> {
    if declared != expected {
        return Err(invalid("Table import entry size differs from the manifest"));
    }
    if declared > limits.max_entry_bytes {
        return Err(exceeded("max_entry_bytes", limits.max_entry_bytes));
    }
    if declared > remaining {
        return Err(exceeded("max_total_bytes", limits.max_total_bytes));
    }
    Ok(())
}

fn read_bounded(reader: impl Read, limit: u64) -> Result<Vec<u8>, TransferError> {
    // Check the actual stream as well as the ZIP directory. Never reserve
    // memory based on an untrusted declared length.
    let mut data = Vec::new();
    reader
        .take(limit.saturating_add(1))
        .read_to_end(&mut data)
        .map_err(|_| invalid("Failed to decompress table import entry"))?;
    if data.len() as u64 != limit {
        return Err(invalid("Table import decompressed size differs from the ZIP directory"));
    }
    Ok(data)
}

fn read_zip_entry<R: Read + Seek>(
    archive: &mut ZipArchive<R>,
    file: &TableExportArchiveFile,
    limits: TableImportLimits,
    remaining: &mut u64,
) -> Result<Vec<u8>, TransferError> {
    let zip_file = archive
        .by_name(&file.entry_path)
        .map_err(|_| invalid("Missing table import entry"))?;
    check_entry_size(zip_file.size(), file.size_bytes, limits, *remaining)?;
    let data = read_bounded(zip_file, file.size_bytes)?;
    *remaining -= file.size_bytes;
    Ok(data)
}

fn read_export_metadata<R: Read + Seek>(
    archive: &mut ZipArchive<R>,
    limits: TableImportLimits,
) -> Result<(TableExportArchiveMetadata, u64), TransferError> {
    if archive.len() > limits.max_entries {
        return Err(exceeded("max_entries", limits.max_entries));
    }
    let metadata_file = archive
        .by_name(TABLE_EXPORT_METADATA_ENTRY)
        .map_err(|_| invalid("Missing table import metadata"))?;
    let size = metadata_file.size();
    if size > limits.max_metadata_bytes {
        return Err(exceeded("max_metadata_bytes", limits.max_metadata_bytes));
    }
    if size > limits.max_total_bytes {
        return Err(exceeded("max_total_bytes", limits.max_total_bytes));
    }
    let metadata_json = read_bounded(metadata_file, size)?;
    let remaining = limits.max_total_bytes - metadata_json.len() as u64;
    let metadata: TableExportArchiveMetadata =
        serde_json::from_slice(&metadata_json).map_err(|error| {
            TransferError::InvalidOperation(format!("Invalid table export metadata: {}", error))
        })?;
    if metadata.format != TABLE_EXPORT_FORMAT || metadata.format_version != 1 {
        return Err(invalid("Unsupported table export archive format"));
    }
    if metadata.files.len().checked_add(1) != Some(archive.len()) {
        return Err(invalid("Inconsistent table import entry count"));
    }
    // Reject invalid manifests before the first segment can be persisted.
    let mut budget = remaining;
    let mut seen = HashSet::new();
    for file in &metadata.files {
        if !is_safe_zip_entry(&file.entry_path)
            || !file.entry_path.starts_with("data/")
            || !seen.insert(&file.entry_path)
        {
            return Err(invalid("Unsafe or duplicate table import entry"));
        }
        let entry = archive
            .by_name(&file.entry_path)
            .map_err(|_| invalid("Missing table import entry"))?;
        check_entry_size(entry.size(), file.size_bytes, limits, budget)?;
        budget -= file.size_bytes;
    }
    Ok((metadata, remaining))
}

fn is_safe_zip_entry(value: &str) -> bool {
    if value.is_empty() || value.starts_with('/') || value.contains('\\') {
        return false;
    }

    Path::new(value)
        .components()
        .all(|component| matches!(component, Component::Normal(_)))
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::{
        schemas::{ColumnDefinition, TableDefinition, TableOptions, TableType},
        KalamDataType, SchemaId, TableId, TableName,
    };
    use kalamdb_system::Manifest;

    use super::*;
    use crate::table_export::{StreamingTableExport, TableExportArchiveMetadata};

    #[test]
    fn bounded_reader_counts_actual_output() {
        assert!(read_bounded(&b"12345"[..], 4).is_err());
        assert_eq!(read_bounded(&b"1234"[..], 4).unwrap(), b"1234");
    }

    #[test]
    fn streaming_export_reads_back_one_segment_at_a_time() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("export.zip");
        let table_id = TableId::new(SchemaId::new("public"), TableName::new("events"));
        let table = TableDefinition::new(
            SchemaId::new("public"),
            TableName::new("events"),
            TableType::Shared,
            vec![ColumnDefinition::primary_key(
                1,
                "id",
                1,
                KalamDataType::BigInt,
            )],
            TableOptions::shared(),
            None,
        )
        .expect("table");
        let manifest = Manifest::new(table_id.clone(), None);
        let mut writer = StreamingTableExport::create(&path).expect("writer");
        writer.write_segment("batch-1.parquet", b"aaa").expect("segment");
        writer.write_segment("batch-2.parquet", b"bbbb").expect("segment");
        let metadata =
            TableExportArchiveMetadata::new(table_id, TableType::Shared, None, table, manifest);
        let stats = writer.finish(metadata).expect("finish");
        assert_eq!(stats.file_count, 2);
        assert_eq!(stats.raw_bytes, 7);

        let defaults = TableImportLimits::default();
        let meta_len = ZipArchive::new(File::open(&path).unwrap())
            .unwrap()
            .by_name(TABLE_EXPORT_METADATA_ENTRY)
            .unwrap()
            .size();
        let mismatch = check_entry_size(5, 4, defaults, 1).unwrap_err().to_string();
        assert!(mismatch.contains("differs from the manifest"));
        for (setting, limits) in [
            (
                format!("max_entries = {}", 2),
                TableImportLimits {
                    max_entries: 2,
                    ..defaults
                },
            ),
            (
                format!("max_metadata_bytes = {}", meta_len - 1),
                TableImportLimits {
                    max_metadata_bytes: meta_len - 1,
                    ..defaults
                },
            ),
            (
                format!("max_entry_bytes = {}", 3),
                TableImportLimits {
                    max_entry_bytes: 3,
                    ..defaults
                },
            ),
            (
                format!("max_total_bytes = {}", meta_len + 6),
                TableImportLimits {
                    max_total_bytes: meta_len + 6,
                    ..defaults
                },
            ),
        ] {
            let err = TableExportArchiveReader::open_with_limits(&path, limits).err().unwrap();
            assert!(err.to_string().contains(&format!("security.table_import.{setting}")), "{err}");
        }
        let mut reader = TableExportArchiveReader::open_with_limits(
            &path,
            TableImportLimits {
                max_total_bytes: meta_len + 7,
                max_entries: 3,
                max_entry_bytes: 4,
                max_metadata_bytes: meta_len,
                ..defaults
            },
        )
        .expect("reader");
        let first = reader.read_next_file().expect("read").expect("first");
        assert_eq!(first.data, b"aaa");
        let second = reader.read_next_file().expect("read").expect("second");
        assert_eq!(second.data, b"bbbb");
        assert!(reader.read_next_file().expect("read").is_none());
    }
}
