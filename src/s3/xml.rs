use crate::error::{MelodiError, Result, xml_escape};
use crate::storage::{
    BucketConfig, ListObjectsResult, ListVersionsResult, MultipartMeta, VersionEntry,
    VersioningStatus,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;

const S3_XMLNS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

pub fn iso8601(dt: &DateTime<Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

pub fn http_date(dt: &DateTime<Utc>) -> String {
    dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

pub fn list_buckets_xml(owner: &str, buckets: &[BucketConfig]) -> String {
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListAllMyBucketsResult xmlns=\"{S3_XMLNS}\">\
         <Owner><ID>{0}</ID><DisplayName>{0}</DisplayName></Owner><Buckets>",
        xml_escape(owner)
    );
    for b in buckets {
        xml.push_str(&format!(
            "<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>",
            xml_escape(&b.name),
            iso8601(&b.created_at)
        ));
    }
    xml.push_str("</Buckets></ListAllMyBucketsResult>");
    xml
}

pub fn bucket_location_xml(region: &str) -> String {
    if region == "us-east-1" {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <LocationConstraint xmlns=\"{S3_XMLNS}\"/>"
        )
    } else {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <LocationConstraint xmlns=\"{S3_XMLNS}\">{}</LocationConstraint>",
            xml_escape(region)
        )
    }
}

pub fn bucket_versioning_xml(status: VersioningStatus) -> String {
    match status.as_s3_str() {
        Some(s) => format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <VersioningConfiguration xmlns=\"{S3_XMLNS}\"><Status>{s}</Status></VersioningConfiguration>"
        ),
        None => format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <VersioningConfiguration xmlns=\"{S3_XMLNS}\"/>"
        ),
    }
}

pub fn list_objects_v2_xml(
    bucket: &str,
    prefix: &str,
    delimiter: Option<&str>,
    max_keys: usize,
    continuation_token: Option<&str>,
    res: &ListObjectsResult,
) -> String {
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListBucketResult xmlns=\"{S3_XMLNS}\">\
         <Name>{}</Name>\
         <Prefix>{}</Prefix>\
         <KeyCount>{}</KeyCount>\
         <MaxKeys>{}</MaxKeys>\
         <IsTruncated>{}</IsTruncated>",
        xml_escape(bucket),
        xml_escape(prefix),
        res.key_count,
        max_keys,
        res.is_truncated
    );
    if let Some(d) = delimiter {
        xml.push_str(&format!("<Delimiter>{}</Delimiter>", xml_escape(d)));
    }
    if let Some(ct) = continuation_token {
        xml.push_str(&format!(
            "<ContinuationToken>{}</ContinuationToken>",
            xml_escape(ct)
        ));
    }
    if let Some(ref next) = res.next_continuation_token {
        xml.push_str(&format!(
            "<NextContinuationToken>{}</NextContinuationToken>",
            xml_escape(next)
        ));
    }
    for obj in &res.contents {
        xml.push_str(&format!(
            "<Contents>\
             <Key>{}</Key>\
             <LastModified>{}</LastModified>\
             <ETag>&quot;{}&quot;</ETag>\
             <Size>{}</Size>\
             <StorageClass>STANDARD</StorageClass>\
             </Contents>",
            xml_escape(&obj.key),
            iso8601(&obj.last_modified),
            xml_escape(&obj.etag),
            obj.size
        ));
    }
    for cp in &res.common_prefixes {
        xml.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            xml_escape(cp)
        ));
    }
    xml.push_str("</ListBucketResult>");
    xml
}

pub fn list_objects_v1_xml(
    bucket: &str,
    prefix: &str,
    delimiter: Option<&str>,
    marker: Option<&str>,
    max_keys: usize,
    res: &ListObjectsResult,
) -> String {
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListBucketResult xmlns=\"{S3_XMLNS}\">\
         <Name>{}</Name>\
         <Prefix>{}</Prefix>\
         <Marker>{}</Marker>\
         <MaxKeys>{}</MaxKeys>\
         <IsTruncated>{}</IsTruncated>",
        xml_escape(bucket),
        xml_escape(prefix),
        xml_escape(marker.unwrap_or("")),
        max_keys,
        res.is_truncated
    );
    if let Some(d) = delimiter {
        xml.push_str(&format!("<Delimiter>{}</Delimiter>", xml_escape(d)));
    }
    if let Some(ref next) = res.next_continuation_token {
        xml.push_str(&format!("<NextMarker>{}</NextMarker>", xml_escape(next)));
    }
    for obj in &res.contents {
        xml.push_str(&format!(
            "<Contents>\
             <Key>{}</Key>\
             <LastModified>{}</LastModified>\
             <ETag>&quot;{}&quot;</ETag>\
             <Size>{}</Size>\
             <StorageClass>STANDARD</StorageClass>\
             </Contents>",
            xml_escape(&obj.key),
            iso8601(&obj.last_modified),
            xml_escape(&obj.etag),
            obj.size
        ));
    }
    for cp in &res.common_prefixes {
        xml.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            xml_escape(cp)
        ));
    }
    xml.push_str("</ListBucketResult>");
    xml
}

pub fn list_versions_xml(
    bucket: &str,
    prefix: &str,
    delimiter: Option<&str>,
    max_keys: usize,
    res: &ListVersionsResult,
) -> String {
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListVersionsResult xmlns=\"{S3_XMLNS}\">\
         <Name>{}</Name>\
         <Prefix>{}</Prefix>\
         <MaxKeys>{}</MaxKeys>\
         <IsTruncated>{}</IsTruncated>",
        xml_escape(bucket),
        xml_escape(prefix),
        max_keys,
        res.is_truncated
    );
    if let Some(d) = delimiter {
        xml.push_str(&format!("<Delimiter>{}</Delimiter>", xml_escape(d)));
    }
    if let Some(ref km) = res.next_key_marker {
        xml.push_str(&format!(
            "<NextKeyMarker>{}</NextKeyMarker>",
            xml_escape(km)
        ));
    }
    if let Some(ref vm) = res.next_version_id_marker {
        xml.push_str(&format!(
            "<NextVersionIdMarker>{}</NextVersionIdMarker>",
            xml_escape(vm)
        ));
    }

    for v in &res.versions {
        if v.is_delete_marker {
            xml.push_str(&format!(
                "<DeleteMarker>\
                 <Key>{}</Key>\
                 <VersionId>{}</VersionId>\
                 <IsLatest>{}</IsLatest>\
                 <LastModified>{}</LastModified>\
                 </DeleteMarker>",
                xml_escape(&v.key),
                xml_escape(&v.version_id),
                v.is_latest,
                iso8601(&v.last_modified)
            ));
        } else {
            xml.push_str(&format!(
                "<Version>\
                 <Key>{}</Key>\
                 <VersionId>{}</VersionId>\
                 <IsLatest>{}</IsLatest>\
                 <LastModified>{}</LastModified>\
                 <ETag>&quot;{}&quot;</ETag>\
                 <Size>{}</Size>\
                 <StorageClass>STANDARD</StorageClass>\
                 </Version>",
                xml_escape(&v.key),
                xml_escape(&v.version_id),
                v.is_latest,
                iso8601(&v.last_modified),
                xml_escape(&v.etag),
                v.size
            ));
        }
    }
    for cp in &res.common_prefixes {
        xml.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            xml_escape(cp)
        ));
    }
    xml.push_str("</ListVersionsResult>");
    xml
}

pub fn copy_object_result_xml(entry: &VersionEntry) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <CopyObjectResult xmlns=\"{S3_XMLNS}\">\
         <ETag>&quot;{}&quot;</ETag>\
         <LastModified>{}</LastModified>\
         </CopyObjectResult>",
        xml_escape(&entry.etag),
        iso8601(&entry.last_modified)
    )
}

pub fn initiate_multipart_xml(bucket: &str, key: &str, upload_id: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <InitiateMultipartUploadResult xmlns=\"{S3_XMLNS}\">\
         <Bucket>{}</Bucket>\
         <Key>{}</Key>\
         <UploadId>{}</UploadId>\
         </InitiateMultipartUploadResult>",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(upload_id)
    )
}

pub fn complete_multipart_xml(location: &str, bucket: &str, key: &str, etag: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <CompleteMultipartUploadResult xmlns=\"{S3_XMLNS}\">\
         <Location>{}</Location>\
         <Bucket>{}</Bucket>\
         <Key>{}</Key>\
         <ETag>&quot;{}&quot;</ETag>\
         </CompleteMultipartUploadResult>",
        xml_escape(location),
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(etag)
    )
}

pub fn list_parts_xml(meta: &MultipartMeta) -> String {
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListPartsResult xmlns=\"{S3_XMLNS}\">\
         <Bucket>{}</Bucket>\
         <Key>{}</Key>\
         <UploadId>{}</UploadId>\
         <StorageClass>STANDARD</StorageClass>\
         <IsTruncated>false</IsTruncated>",
        xml_escape(&meta.bucket),
        xml_escape(&meta.key),
        xml_escape(&meta.upload_id)
    );
    for p in meta.parts.values() {
        xml.push_str(&format!(
            "<Part>\
             <PartNumber>{}</PartNumber>\
             <LastModified>{}</LastModified>\
             <ETag>&quot;{}&quot;</ETag>\
             <Size>{}</Size>\
             </Part>",
            p.part_number,
            iso8601(&p.last_modified),
            xml_escape(&p.etag),
            p.size
        ));
    }
    xml.push_str("</ListPartsResult>");
    xml
}

pub fn list_multipart_uploads_xml(bucket: &str, uploads: &[MultipartMeta]) -> String {
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListMultipartUploadsResult xmlns=\"{S3_XMLNS}\">\
         <Bucket>{}</Bucket>\
         <IsTruncated>false</IsTruncated>",
        xml_escape(bucket)
    );
    for u in uploads {
        xml.push_str(&format!(
            "<Upload>\
             <Key>{}</Key>\
             <UploadId>{}</UploadId>\
             <StorageClass>STANDARD</StorageClass>\
             <Initiated>{}</Initiated>\
             </Upload>",
            xml_escape(&u.key),
            xml_escape(&u.upload_id),
            iso8601(&u.created_at)
        ));
    }
    xml.push_str("</ListMultipartUploadsResult>");
    xml
}

// =========================================================================
// Request XML Deserialization
// =========================================================================

#[derive(Debug, Deserialize)]
pub struct VersioningConfigurationXml {
    #[serde(rename = "Status")]
    pub status: Option<String>,
}

pub fn parse_versioning_xml(body: &[u8]) -> Result<VersioningStatus> {
    let text = std::str::from_utf8(body)
        .map_err(|e| MelodiError::MalformedXml(format!("Invalid UTF-8: {e}")))?;
    let parsed: VersioningConfigurationXml = quick_xml::de::from_str(text)
        .map_err(|e| MelodiError::MalformedXml(format!("Invalid VersioningConfiguration: {e}")))?;
    match parsed.status.as_deref() {
        Some("Enabled") => Ok(VersioningStatus::Enabled),
        Some("Suspended") => Ok(VersioningStatus::Suspended),
        other => Err(MelodiError::MalformedXml(format!(
            "Invalid versioning status: {other:?}"
        ))),
    }
}

#[derive(Debug, Deserialize)]
pub struct DeleteRequestXml {
    #[serde(rename = "Object", default)]
    pub objects: Vec<DeleteObjectItemXml>,
    #[serde(rename = "Quiet", default)]
    pub quiet: bool,
}

#[derive(Debug, Deserialize)]
pub struct DeleteObjectItemXml {
    #[serde(rename = "Key")]
    pub key: String,
    #[serde(rename = "VersionId")]
    pub version_id: Option<String>,
}

pub fn parse_delete_objects_xml(body: &[u8]) -> Result<DeleteRequestXml> {
    let text = std::str::from_utf8(body)
        .map_err(|e| MelodiError::MalformedXml(format!("Invalid UTF-8: {e}")))?;
    quick_xml::de::from_str(text)
        .map_err(|e| MelodiError::MalformedXml(format!("Invalid Delete XML: {e}")))
}

#[derive(Debug, Deserialize)]
pub struct CompleteMultipartUploadXml {
    #[serde(rename = "Part", default)]
    pub parts: Vec<CompletedPartXml>,
}

#[derive(Debug, Deserialize)]
pub struct CompletedPartXml {
    #[serde(rename = "PartNumber")]
    pub part_number: u32,
    #[serde(rename = "ETag", default)]
    pub etag: String,
}

pub fn parse_complete_multipart_xml(body: &[u8]) -> Result<Vec<(u32, String)>> {
    let text = std::str::from_utf8(body)
        .map_err(|e| MelodiError::MalformedXml(format!("Invalid UTF-8: {e}")))?;
    let parsed: CompleteMultipartUploadXml = quick_xml::de::from_str(text)
        .map_err(|e| MelodiError::MalformedXml(format!("Invalid CompleteMultipartUpload: {e}")))?;
    Ok(parsed
        .parts
        .into_iter()
        .map(|p| (p.part_number, p.etag))
        .collect())
}
