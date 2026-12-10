//! File upload utilities for FILE datatype.
//!
//! Provides functions for:
//! - Parsing multipart form data with files
//! - Extracting FILE("name") placeholders from SQL
//! - Substituting placeholders with FileRef JSON
//! - Staging and finalizing files

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use actix_multipart::Multipart;
use actix_web::{web, Either};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use kalamdb_commons::{
    models::{ids::StorageId, SchemaId, TableId, UserId},
    schemas::TableType,
};
use kalamdb_configs::FileUploadSettings;
use kalamdb_filestore::FileStorageService;
use kalamdb_serialization::{decode_bounded_json_as, DomainDecodeBudget};
use kalamdb_system::{FileRef, FileSubfolderState};

use super::models::{ErrorCode, FileError, ParsedMultipartRequest, ParsedSqlPayload, QueryRequest};
use crate::http::{input_limits::MultipartFields, HTTP_PAYLOAD_BODY_LIMIT};

const MAX_MULTIPART_BUFFERED_BYTES: usize = HTTP_PAYLOAD_BODY_LIMIT;
const MAX_MULTIPART_TEXT_FIELD_SIZE: usize = kalamdb_commons::constants::MAX_SQL_QUERY_LENGTH;
const MAX_NAMESPACE_FIELD_SIZE: usize = 4096;

struct StagingDirectoryGuard {
    path: PathBuf,
}

impl StagingDirectoryGuard {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for StagingDirectoryGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn account_multipart_bytes(
    total_buffered_bytes: &mut usize,
    chunk_len: usize,
) -> Result<(), FileError> {
    let next_total = total_buffered_bytes
        .checked_add(chunk_len)
        .ok_or_else(|| FileError::new(ErrorCode::FileTooLarge, "Multipart request is too large"))?;

    if next_total > MAX_MULTIPART_BUFFERED_BYTES {
        return Err(FileError::new(
            ErrorCode::FileTooLarge,
            format!(
                "Multipart request exceeds maximum buffered size of {} bytes",
                MAX_MULTIPART_BUFFERED_BYTES
            ),
        ));
    }

    *total_buffered_bytes = next_total;
    Ok(())
}

fn append_limited_field_chunk(
    data: &mut BytesMut,
    chunk: &[u8],
    field_name: &str,
    field_limit: usize,
    total_buffered_bytes: &mut usize,
) -> Result<(), FileError> {
    let next_len = data.len().checked_add(chunk.len()).ok_or_else(|| {
        FileError::new(
            ErrorCode::FileTooLarge,
            format!("Multipart field '{}' is too large", field_name),
        )
    })?;

    if next_len > field_limit {
        return Err(FileError::new(
            ErrorCode::FileTooLarge,
            format!(
                "Multipart field '{}' exceeds maximum size of {} bytes",
                field_name, field_limit
            ),
        ));
    }

    account_multipart_bytes(total_buffered_bytes, chunk.len())?;
    data.extend_from_slice(chunk);
    Ok(())
}

/// Parse a multipart form request containing SQL and files
pub async fn parse_multipart_request(
    mut payload: Multipart,
    config: &FileUploadSettings,
) -> Result<ParsedMultipartRequest, FileError> {
    let max_file_size = config.max_size_bytes;
    let max_files = config.max_files_per_request;
    const MAX_FILE_PART_SIZE: usize = HTTP_PAYLOAD_BODY_LIMIT;

    let mut sql: Option<String> = None;
    let mut params_json: Option<String> = None;
    let mut namespace_id: Option<SchemaId> = None;
    let mut files: HashMap<String, (String, Bytes, Option<String>)> = HashMap::new();
    let mut file_count = 0;
    let mut total_buffered_bytes = 0usize;
    let mut fields = MultipartFields::default();

    while let Some(field_result) = payload.next().await {
        let mut field = match field_result {
            Ok(f) => f,
            Err(e) => {
                return Err(FileError::new(
                    ErrorCode::InvalidInput,
                    format!("Multipart parse error: {}", e),
                ));
            },
        };

        let content_disposition = match field.content_disposition() {
            Some(cd) => cd,
            None => {
                return Err(FileError::new(
                    ErrorCode::InvalidInput,
                    "Missing multipart disposition",
                ));
            },
        };
        let field_name = content_disposition.get_name().unwrap_or("").to_string();
        fields
            .accept(&field_name)
            .map_err(|message| FileError::new(ErrorCode::InvalidInput, message))?;

        if field_name == "sql" {
            let mut data = BytesMut::new();
            while let Some(chunk) = field.next().await {
                match chunk {
                    Ok(bytes) => append_limited_field_chunk(
                        &mut data,
                        &bytes,
                        "sql",
                        MAX_MULTIPART_TEXT_FIELD_SIZE,
                        &mut total_buffered_bytes,
                    )?,
                    Err(e) => {
                        return Err(FileError::new(
                            ErrorCode::InvalidInput,
                            format!("Failed to read SQL field: {}", e),
                        ));
                    },
                }
            }
            sql = Some(strict_text_field(&data, "sql")?);
        } else if field_name == "params" {
            let mut data = BytesMut::new();
            while let Some(chunk) = field.next().await {
                match chunk {
                    Ok(bytes) => append_limited_field_chunk(
                        &mut data,
                        &bytes,
                        "params",
                        MAX_MULTIPART_TEXT_FIELD_SIZE,
                        &mut total_buffered_bytes,
                    )?,
                    Err(e) => {
                        return Err(FileError::new(
                            ErrorCode::InvalidInput,
                            format!("Failed to read params field: {}", e),
                        ));
                    },
                }
            }
            params_json = Some(strict_text_field(&data, "params")?);
        } else if field_name == "namespace_id" {
            let mut data = BytesMut::new();
            while let Some(chunk) = field.next().await {
                match chunk {
                    Ok(bytes) => append_limited_field_chunk(
                        &mut data,
                        &bytes,
                        "namespace_id",
                        MAX_NAMESPACE_FIELD_SIZE,
                        &mut total_buffered_bytes,
                    )?,
                    Err(e) => {
                        return Err(FileError::new(
                            ErrorCode::InvalidInput,
                            format!("Failed to read namespace_id field: {}", e),
                        ));
                    },
                }
            }
            namespace_id = Some(SchemaId::new(&strict_text_field(&data, "namespace_id")?));
        } else if field_name.starts_with("file:") {
            if file_count >= max_files {
                return Err(FileError::new(
                    ErrorCode::TooManyFiles,
                    format!("Too many files: maximum {} allowed", max_files),
                ));
            }

            let Some(file_key) = field_name.strip_prefix("file:").map(str::to_string) else {
                continue;
            };
            let original_name = content_disposition
                .get_filename()
                .map(|s| s.to_string())
                .unwrap_or_else(|| file_key.clone());
            let mime_type = field.content_type().map(|m| m.to_string());

            if file_key.is_empty() || original_name.len() > 4096 {
                return Err(FileError::new(ErrorCode::InvalidInput, "Invalid file metadata"));
            }
            let mut data = BytesMut::new();
            while let Some(chunk) = field.next().await {
                match chunk {
                    Ok(bytes) => {
                        let next_len = data.len().checked_add(bytes.len()).ok_or_else(|| {
                            FileError::new(
                                ErrorCode::FileTooLarge,
                                format!("File '{}' is too large", original_name),
                            )
                        })?;
                        if next_len > max_file_size {
                            return Err(FileError::new(
                                ErrorCode::FileTooLarge,
                                format!(
                                    "File '{}' exceeds maximum size of {} bytes",
                                    original_name, max_file_size
                                ),
                            ));
                        }
                        if next_len > MAX_FILE_PART_SIZE {
                            return Err(FileError::new(
                                ErrorCode::FileTooLarge,
                                "File exceeds absolute maximum size",
                            ));
                        }
                        account_multipart_bytes(&mut total_buffered_bytes, bytes.len())?;
                        data.extend_from_slice(&bytes);
                    },
                    Err(e) => {
                        return Err(FileError::new(
                            ErrorCode::InvalidInput,
                            format!("Failed to read file '{}': {}", file_key, e),
                        ));
                    },
                }
            }

            files.insert(file_key, (original_name, data.freeze(), mime_type));
            file_count += 1;
        } else {
            return Err(FileError::new(ErrorCode::InvalidInput, "Unknown multipart field"));
        }
    }

    let sql =
        sql.ok_or_else(|| FileError::new(ErrorCode::EmptySql, "SQL statement is required"))?;

    if sql.trim().is_empty() {
        return Err(FileError::new(ErrorCode::EmptySql, "SQL statement is required"));
    }

    Ok(ParsedMultipartRequest {
        sql,
        params_json,
        namespace_id,
        files,
    })
}

fn strict_text_field(data: &[u8], name: &str) -> Result<String, FileError> {
    std::str::from_utf8(data)
        .map(str::to_owned)
        .map_err(|_| FileError::new(ErrorCode::InvalidInput, format!("Invalid UTF-8 in {name}")))
}

/// Parse JSON or multipart SQL payload
pub async fn parse_sql_payload(
    payload: Either<web::Json<QueryRequest>, Multipart>,
    config: &FileUploadSettings,
) -> Result<ParsedSqlPayload, FileError> {
    match payload {
        Either::Left(req) => {
            let req = req.into_inner();
            Ok(ParsedSqlPayload {
                sql: req.sql,
                params: req.params,
                namespace_id: req.namespace_id,
                files: None,
                is_multipart: false,
            })
        },
        Either::Right(multipart) => {
            let parsed = parse_multipart_request(multipart, config).await?;
            let params = match parsed.params_json {
                Some(json_str) => Some(
                    decode_bounded_json_as::<Vec<serde_json::Value>>(
                        json_str.as_bytes(),
                        DomainDecodeBudget {
                            max_wire_bytes: MAX_MULTIPART_TEXT_FIELD_SIZE,
                            ..DomainDecodeBudget::default()
                        },
                    )
                    .map_err(|error| {
                        FileError::new(
                            ErrorCode::InvalidParameter,
                            format!("Invalid params JSON array: {error}"),
                        )
                    })?,
                ),
                None => None,
            };

            Ok(ParsedSqlPayload {
                sql: parsed.sql,
                params,
                namespace_id: parsed.namespace_id,
                files: Some(parsed.files),
                is_multipart: true,
            })
        },
    }
}

/// Cheap guard before the full FILE("name") / file_put("name") scan.
#[inline]
pub fn sql_may_contain_file_placeholder(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    bytes.windows(5).any(|window| window.eq_ignore_ascii_case(b"file("))
        || bytes.windows(9).any(|window| window.eq_ignore_ascii_case(b"file_put("))
}

/// Extract FILE("name") or file_put("name") placeholders from SQL string.
///
/// Matches patterns like:
/// - FILE("avatar")
/// - FILE('invoice_pdf')
/// - file_put("my-file")
/// - pg_catalog.file_put('avatar')
pub fn extract_file_placeholders(sql: &str) -> Vec<String> {
    let mut placeholders = Vec::new();
    let bytes = sql.as_bytes();
    let mut idx = 0;

    while idx < bytes.len() {
        let matched_len = if bytes[idx..].len() >= 9
            && bytes[idx..idx + 9].eq_ignore_ascii_case(b"file_put(")
        {
            Some(9)
        } else if bytes[idx..].len() >= 5 && bytes[idx..idx + 5].eq_ignore_ascii_case(b"file(") {
            Some(5)
        } else {
            None
        };

        if let Some(prefix_len) = matched_len {
            idx += prefix_len;
            let rest = &sql[idx..];
            let trimmed = rest.trim_start();
            idx += rest.len() - trimmed.len();
            let mut chars = sql[idx..].chars();
            if let Some(quote @ ('"' | '\'')) = chars.next() {
                let mut name = String::new();
                let mut closed = false;
                for c in chars.by_ref() {
                    if c == quote {
                        closed = true;
                        break;
                    }
                    name.push(c);
                }
                if closed && !name.is_empty() {
                    placeholders.push(name);
                }
            }
        } else {
            idx += 1;
        }
    }

    placeholders
}

/// Replace FILE("name") / file_put("name") placeholders in SQL with FileRef JSON strings
pub fn substitute_file_placeholders(sql: &str, file_refs: &HashMap<String, FileRef>) -> String {
    let mut result = sql.to_string();

    for (name, file_ref) in file_refs {
        // Build patterns to match: FILE("name"), FILE('name'), file_put("name"), etc.
        let patterns = [
            format!(r#"pg_catalog.file_put("{}")"#, name),
            format!(r#"pg_catalog.file_put('{}')"#, name),
            format!(r#"PG_CATALOG.FILE_PUT("{}")"#, name),
            format!(r#"PG_CATALOG.FILE_PUT('{}')"#, name),
            format!(r#"FILE_PUT("{}")"#, name),
            format!(r#"FILE_PUT('{}')"#, name),
            format!(r#"file_put("{}")"#, name),
            format!(r#"file_put('{}')"#, name),
            format!(r#"FILE("{}")"#, name),
            format!(r#"FILE('{}')"#, name),
            format!(r#"file("{}")"#, name),
            format!(r#"file('{}')"#, name),
            format!(r#"File("{}")"#, name),
            format!(r#"File('{}')"#, name),
        ];

        // Serialize FileRef to JSON and escape for SQL string
        let json = file_ref.to_json();
        let escaped = json.replace('\'', "''"); // Escape single quotes for SQL
        let replacement = format!("'{}'", escaped);

        for pattern in patterns {
            result = result.replace(&pattern, &replacement);
        }
    }

    result
}

/// Stage files and create FileRef values
pub async fn stage_and_finalize_files(
    file_service: &FileStorageService,
    files: &HashMap<String, (String, Bytes, Option<String>)>,
    storage_id: &StorageId,
    table_type: TableType,
    table_id: &TableId,
    user_id: Option<&UserId>,
    subfolder_state: &mut FileSubfolderState,
    shard_id: Option<u32>,
) -> Result<HashMap<String, FileRef>, FileError> {
    let mut file_refs = HashMap::new();

    // Create a temporary staging directory
    let request_id = uuid::Uuid::new_v4().to_string();
    let system_id = kalamdb_commons::UserId::system();
    let uid = user_id.unwrap_or(&system_id);

    let staging_dir = StagingDirectoryGuard::new(
        file_service.create_staging_dir(&request_id, uid).map_err(|e| {
            FileError::new(ErrorCode::InternalError, format!("Failed to create staging dir: {}", e))
        })?,
    );

    for (placeholder_name, (original_name, data, mime_type)) in files {
        // Stage the file
        let staged = file_service
            .stage_file(
                staging_dir.path(),
                placeholder_name,
                original_name,
                data.clone(),
                mime_type.as_deref(),
            )
            .map_err(|e| {
                FileError::new(ErrorCode::InternalError, format!("Failed to stage file: {}", e))
            })?;

        // Finalize to permanent storage
        let file_ref = file_service
            .finalize_file(
                &staged,
                storage_id,
                table_type,
                table_id,
                user_id,
                subfolder_state,
                shard_id,
            )
            .await
            .map_err(|e| {
                FileError::new(ErrorCode::InternalError, format!("Failed to finalize file: {}", e))
            })?;

        file_refs.insert(placeholder_name.clone(), file_ref);
    }

    Ok(file_refs)
}

/// Parse table name from INSERT/UPDATE SQL to determine target table
/// Returns TableId or None if cannot parse
#[cfg(test)]
pub fn extract_table_from_sql(sql: &str, default_namespace: &SchemaId) -> Option<TableId> {
    kalamdb_sql::extract_dml_table_id(sql, default_namespace)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_staging_directory_guard_cleans_up_on_early_return() {
        let staging_dir =
            std::env::temp_dir().join(format!("kalamdb-staging-guard-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&staging_dir).unwrap();
        std::fs::write(staging_dir.join("upload"), b"rejected body").unwrap();

        let result: Result<(), ()> = {
            let _guard = StagingDirectoryGuard::new(staging_dir.clone());
            Err(())
        };

        assert!(result.is_err());
        assert!(!staging_dir.exists());
    }

    #[test]
    fn test_append_limited_field_chunk_rejects_oversized_text_field() {
        let mut data = BytesMut::new();
        let mut total_buffered_bytes = 0usize;
        let chunk = vec![b'a'; MAX_MULTIPART_TEXT_FIELD_SIZE + 1];

        let err = append_limited_field_chunk(
            &mut data,
            &chunk,
            "sql",
            MAX_MULTIPART_TEXT_FIELD_SIZE,
            &mut total_buffered_bytes,
        )
        .expect_err("oversized SQL multipart field should be rejected");

        assert_eq!(err.code, ErrorCode::FileTooLarge);
        assert!(data.is_empty());
        assert_eq!(total_buffered_bytes, 0);
    }

    #[test]
    fn test_append_limited_field_chunk_rejects_total_buffer_growth() {
        let mut data = BytesMut::new();
        let mut total_buffered_bytes = MAX_MULTIPART_BUFFERED_BYTES;

        let err = append_limited_field_chunk(
            &mut data,
            b"a",
            "params",
            MAX_MULTIPART_TEXT_FIELD_SIZE,
            &mut total_buffered_bytes,
        )
        .expect_err("multipart total buffered size should be capped");

        assert_eq!(err.code, ErrorCode::FileTooLarge);
        assert!(data.is_empty());
        assert_eq!(total_buffered_bytes, MAX_MULTIPART_BUFFERED_BYTES);
    }

    #[test]
    fn test_extract_file_placeholders() {
        let sql = r#"INSERT INTO messages (avatar, doc) VALUES (FILE("avatar"), FILE('document'))"#;
        let placeholders = extract_file_placeholders(sql);
        assert_eq!(placeholders, vec!["avatar", "document"]);
    }

    #[test]
    fn test_extract_file_placeholders_case_insensitive() {
        let sql = r#"INSERT INTO t (f) VALUES (file("myfile"))"#;
        let placeholders = extract_file_placeholders(sql);
        assert_eq!(placeholders, vec!["myfile"]);
    }

    #[test]
    fn test_extract_file_placeholders_with_dashes() {
        let sql = r#"INSERT INTO t (f) VALUES (FILE("my-file-name"))"#;
        let placeholders = extract_file_placeholders(sql);
        assert_eq!(placeholders, vec!["my-file-name"]);
    }

    #[test]
    fn test_extract_file_placeholders_no_files() {
        let sql = "INSERT INTO messages (content) VALUES ('hello')";
        let placeholders = extract_file_placeholders(sql);
        assert!(placeholders.is_empty());
    }

    #[test]
    fn test_substitute_file_placeholders() {
        let sql = r#"INSERT INTO t (f) VALUES (FILE("avatar"))"#;
        let file_ref = FileRef::new(
            "123".to_string(),
            "f0001".to_string(),
            "avatar.png".to_string(),
            1024,
            "image/png".to_string(),
            "abc123".to_string(),
        );
        let mut refs = HashMap::new();
        refs.insert("avatar".to_string(), file_ref);

        let result = substitute_file_placeholders(sql, &refs);
        assert!(result.contains("'{")); // Contains JSON string
        assert!(!result.contains("FILE"));
    }

    #[test]
    fn test_extract_table_from_insert() {
        let sql = "INSERT INTO myapp.users (name) VALUES ('Alice')";
        let table_id = extract_table_from_sql(sql, &SchemaId::default_ns());
        assert!(table_id.is_some());
        let tid = table_id.unwrap();
        assert_eq!(tid.namespace_id().as_str(), "myapp");
        assert_eq!(tid.table_name().as_str(), "users");
    }

    #[test]
    fn test_extract_table_from_insert_no_namespace() {
        let sql = "INSERT INTO users (name) VALUES ('Alice')";
        let table_id = extract_table_from_sql(sql, &SchemaId::default_ns());
        assert!(table_id.is_some());
        let tid = table_id.unwrap();
        assert_eq!(tid.namespace_id().as_str(), "default");
        assert_eq!(tid.table_name().as_str(), "users");
    }
}
