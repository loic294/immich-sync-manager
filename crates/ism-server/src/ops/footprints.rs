//! Library locations protected by a managed operation.

use ism_core::dto::{CreateUpload, Location};
use serde_json::Value;

use crate::error::AppResult;
use crate::{files, state::AppState};

pub fn overlaps(a: &str, b: &str) -> bool {
    a.is_empty()
        || b.is_empty()
        || a == b
        || a.strip_prefix(b).is_some_and(|tail| tail.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|tail| tail.starts_with('/'))
}

fn collect_locations(value: &Value, out: &mut Vec<Location>) -> AppResult<()> {
    if let Some(root_id) = value.get("root_id").and_then(Value::as_str)
        && let Some(path) = value.get("path").and_then(Value::as_str)
    {
        files::parse_rel(path)?;
        out.push(Location {
            root_id: root_id.to_owned(),
            path: path.to_owned(),
        });
    }
    match value {
        Value::Object(fields) => {
            for child in fields.values() {
                collect_locations(child, out)?;
            }
        }
        Value::Array(items) => {
            for child in items {
                collect_locations(child, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Includes indirect upload destinations and trash locations; missing records fail closed.
pub async fn request_locations(state: &AppState, request: &Value) -> AppResult<Vec<Location>> {
    let mut locations = Vec::new();
    collect_locations(request, &mut locations)?;
    if let Some(actions) = request.get("actions").and_then(Value::as_array) {
        for action in actions {
            if let Some(upload_id) = action.get("upload_id").and_then(Value::as_str) {
                let raw: String =
                    sqlx::query_scalar("SELECT request_json FROM uploads WHERE id=$1")
                        .bind(upload_id)
                        .fetch_one(&state.db)
                        .await?;
                let upload: CreateUpload = serde_json::from_str(&raw)?;
                let folder = files::parse_rel(&upload.target.path)?;
                for name in upload.files.iter().map(|file| file.name.as_str()).chain(
                    upload
                        .existing_original
                        .iter()
                        .map(|file| file.name.as_str()),
                ) {
                    let path = folder
                        .join(name)
                        .map_err(crate::error::AppError::internal)?;
                    files::parse_rel(path.as_str())?;
                    locations.push(Location {
                        root_id: upload.target.root_id.clone(),
                        path: path.to_string(),
                    });
                }
            }
            if let Some(trash_id) = action.get("trash_id").and_then(Value::as_str) {
                let (root_id, path): (String, String) =
                    sqlx::query_as("SELECT root_id,path FROM trash WHERE id=$1")
                        .bind(trash_id)
                        .fetch_one(&state.db)
                        .await?;
                files::parse_rel(&path)?;
                locations.push(Location { root_id, path });
            }
        }
    }
    Ok(locations)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn overlap_uses_components_and_protects_the_root() {
        assert!(overlaps("", "album/photo.jpg"));
        assert!(overlaps("album", "album/photo.jpg"));
        assert!(overlaps("album/photo.jpg", "album"));
        assert!(overlaps("album", "album"));
        assert!(!overlaps("album", "albums/photo.jpg"));
        assert!(!overlaps("album/a.jpg", "album/b.jpg"));
    }

    #[test]
    fn recursive_locations_reject_unsafe_paths() {
        let mut locations = Vec::new();
        collect_locations(
            &serde_json::json!({"actions":[{"source":{"root_id":"root-1","path":"album/a.jpg"}}]}),
            &mut locations,
        )
        .unwrap();
        assert_eq!(locations.len(), 1);
        assert!(
            collect_locations(
                &serde_json::json!({"target":{"root_id":"root-1","path":"../outside"}}),
                &mut locations,
            )
            .is_err()
        );
    }
}
