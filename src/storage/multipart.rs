use crate::error::{MelodiError, Result};
use crate::storage::fs::{FsStorage, META_FILE};
use crate::storage::metadata::{MultipartMeta, PartMeta, VersionEntry};
use bytes::Bytes;
use chrono::Utc;
use futures::{Stream, StreamExt};
use md5::{Digest, Md5};
use std::collections::BTreeMap;
use std::path::PathBuf;
use tokio::fs::{self, File};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

impl FsStorage {
    fn upload_dir(&self, upload_id: &str) -> PathBuf {
        let safe_id: String = upload_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .collect();
        self.multipart_dir().join(safe_id)
    }

    pub async fn create_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
    ) -> Result<MultipartMeta> {
        self.head_bucket(bucket).await?;
        self.object_meta_dir(bucket, key)?; // validates bucket & key

        let upload_id = Uuid::new_v4().to_string();
        let dir = self.upload_dir(&upload_id);
        fs::create_dir_all(&dir).await?;

        let meta = MultipartMeta {
            upload_id: upload_id.clone(),
            bucket: bucket.to_string(),
            key: key.to_string(),
            content_type,
            user_metadata,
            created_at: Utc::now(),
            parts: BTreeMap::new(),
        };
        self.atomic_write_json(&dir.join(META_FILE), &meta).await?;
        Ok(meta)
    }

    pub async fn upload_part_stream<S, E>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        mut stream: S,
    ) -> Result<PartMeta>
    where
        S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        if !(1..=10000).contains(&part_number) {
            return Err(MelodiError::InvalidArgument(
                "Part number must be between 1 and 10000".to_string(),
            ));
        }

        let dir = self.upload_dir(upload_id);
        let meta_path = dir.join(META_FILE);
        if !meta_path.exists() {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }

        // Write part atomically via tmp
        let tmp_path = self.tmp_dir().join(format!("part_{}.tmp", Uuid::new_v4()));
        let mut tmp_file = File::create(&tmp_path).await?;
        let mut hasher = Md5::new();
        let mut size: u64 = 0;

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res
                .map_err(|e| MelodiError::Internal(format!("Part stream error: {e}")))?;
            if !chunk.is_empty() {
                hasher.update(&chunk);
                tmp_file.write_all(&chunk).await?;
                size += chunk.len() as u64;
            }
        }
        tmp_file.flush().await?;
        tmp_file.sync_data().await?;
        drop(tmp_file);

        let etag = hex::encode(hasher.finalize());
        let part_dest = dir.join(format!("part_{part_number}.data"));
        fs::rename(&tmp_path, &part_dest).await?;

        let _guard = self.locks.write_lock("__multipart__", upload_id).await;
        let raw = fs::read(&meta_path)
            .await
            .map_err(|_| MelodiError::NoSuchUpload(upload_id.to_string()))?;
        let mut meta: MultipartMeta = serde_json::from_slice(&raw)
            .map_err(|e| MelodiError::Internal(format!("Corrupt multipart meta: {e}")))?;

        if meta.bucket != bucket || meta.key != key {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }

        let part_meta = PartMeta {
            part_number,
            etag,
            size,
            last_modified: Utc::now(),
        };
        meta.parts.insert(part_number, part_meta.clone());
        self.atomic_write_json(&meta_path, &meta).await?;
        Ok(part_meta)
    }

    pub async fn complete_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        requested_parts: &[(u32, String)],
    ) -> Result<VersionEntry> {
        let bucket_cfg = self.head_bucket(bucket).await?;
        let obj_dir = self.object_meta_dir(bucket, key)?;
        let dir = self.upload_dir(upload_id);
        let meta_path = dir.join(META_FILE);

        if !meta_path.exists() {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }

        let _guard = self.locks.write_lock("__multipart__", upload_id).await;
        let raw = fs::read(&meta_path)
            .await
            .map_err(|_| MelodiError::NoSuchUpload(upload_id.to_string()))?;
        let meta: MultipartMeta = serde_json::from_slice(&raw)
            .map_err(|e| MelodiError::Internal(format!("Corrupt multipart meta: {e}")))?;

        if meta.bucket != bucket || meta.key != key {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }
        if requested_parts.is_empty() {
            return Err(MelodiError::InvalidPart(
                "No parts provided in CompleteMultipartUpload".to_string(),
            ));
        }

        // Verify ascending part order & matching ETags
        let mut prev_num = 0u32;
        for (part_num, req_etag) in requested_parts {
            if *part_num <= prev_num {
                return Err(MelodiError::InvalidPartOrder);
            }
            prev_num = *part_num;

            let stored = meta.parts.get(part_num).ok_or_else(|| {
                MelodiError::InvalidPart(format!("Part {part_num} not found"))
            })?;
            let clean_req = req_etag.trim_matches('"');
            if !clean_req.is_empty() && clean_req != stored.etag {
                return Err(MelodiError::InvalidPart(format!(
                    "ETag mismatch for part {part_num}"
                )));
            }
        }

        // Assemble parts into a single temp file + compute S3 composite ETag
        let tmp_path = self.tmp_dir().join(format!("mp_final_{}.tmp", Uuid::new_v4()));
        let mut final_file = File::create(&tmp_path).await?;
        let mut composite_md5 = Md5::new();
        let mut total_size: u64 = 0;

        for (part_num, _) in requested_parts {
            let stored = &meta.parts[part_num];
            let part_path = dir.join(format!("part_{part_num}.data"));
            let mut pf = File::open(&part_path).await.map_err(|_| {
                MelodiError::InvalidPart(format!("Missing data for part {part_num}"))
            })?;
            let copied = tokio::io::copy(&mut pf, &mut final_file).await?;
            total_size += copied;

            if let Ok(md5_bytes) = hex::decode(&stored.etag) {
                composite_md5.update(&md5_bytes);
            }
        }

        final_file.flush().await?;
        final_file.sync_data().await?;
        drop(final_file);

        let final_etag = format!(
            "{}-{}",
            hex::encode(composite_md5.finalize()),
            requested_parts.len()
        );

        let version = self
            .commit_object_file(
                &bucket_cfg,
                key,
                &obj_dir,
                &tmp_path,
                final_etag,
                total_size,
                meta.content_type,
                meta.user_metadata,
            )
            .await?;

        let _ = fs::remove_dir_all(&dir).await;
        Ok(version)
    }

    pub async fn abort_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<()> {
        let dir = self.upload_dir(upload_id);
        let meta_path = dir.join(META_FILE);
        if !meta_path.exists() {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }
        let raw = fs::read(&meta_path).await?;
        let meta: MultipartMeta = serde_json::from_slice(&raw)
            .map_err(|e| MelodiError::Internal(format!("Corrupt multipart meta: {e}")))?;
        if meta.bucket != bucket || meta.key != key {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }
        fs::remove_dir_all(&dir).await?;
        Ok(())
    }

    pub async fn list_parts(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<MultipartMeta> {
        let dir = self.upload_dir(upload_id);
        let meta_path = dir.join(META_FILE);
        if !meta_path.exists() {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }
        let raw = fs::read(&meta_path).await?;
        let meta: MultipartMeta = serde_json::from_slice(&raw)
            .map_err(|e| MelodiError::Internal(format!("Corrupt multipart meta: {e}")))?;
        if meta.bucket != bucket || meta.key != key {
            return Err(MelodiError::NoSuchUpload(upload_id.to_string()));
        }
        Ok(meta)
    }

    pub async fn list_multipart_uploads(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> Result<Vec<MultipartMeta>> {
        self.head_bucket(bucket).await?;
        let mp_dir = self.multipart_dir();
        let mut uploads = Vec::new();
        if !mp_dir.exists() {
            return Ok(uploads);
        }
        let mut rd = fs::read_dir(&mp_dir).await?;
        while let Some(entry) = rd.next_entry().await? {
            if entry.file_type().await?.is_dir() {
                let meta_path = entry.path().join(META_FILE);
                if let Ok(raw) = fs::read(&meta_path).await
                    && let Ok(meta) = serde_json::from_slice::<MultipartMeta>(&raw)
                    && meta.bucket == bucket
                    && meta.key.starts_with(prefix)
                {
                    uploads.push(meta);
                }
            }
        }
        uploads.sort_by(|a, b| a.key.cmp(&b.key).then(a.created_at.cmp(&b.created_at)));
        Ok(uploads)
    }
}
