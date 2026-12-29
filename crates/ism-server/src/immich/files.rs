//! External-library file references and guarded sidecar changes through Immich's API.

use serde::{Deserialize, Serialize};
use serde_json::json;

use super::api::{Api, ApiError};

impl From<ApiError> for crate::error::AppError {
    fn from(error: ApiError) -> Self {
        Self::conflict("immich_error", crate::error::redact(&error.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Asset {
    pub id: String,
    #[serde(alias = "owner_id")]
    pub owner_id: String,
    #[serde(alias = "library_id")]
    pub library_id: Option<String>,
    #[serde(alias = "original_path")]
    pub original_path: String,
    #[serde(alias = "live_photo_video_id")]
    pub live_photo_video_id: Option<String>,
    #[serde(alias = "stack_id")]
    pub stack_id: Option<String>,
    #[serde(alias = "duplicate_id")]
    pub duplicate_id: Option<String>,
    #[serde(rename = "isTrashed", alias = "trashed")]
    pub trashed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sidecar {
    pub id: String,
    #[serde(alias = "assetId")]
    pub asset_id: String,
    pub path: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SidecarReference {
    id: String,
    asset_id: String,
    path: String,
    asset: Asset,
}

#[derive(Default)]
pub struct References {
    pub assets: Vec<Asset>,
    pub sidecars: Vec<(Sidecar, Asset)>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    assets: Vec<Asset>,
    sidecars: Vec<SidecarReference>,
    #[serde(deserialize_with = "required_cursor")]
    next_cursor: Option<String>,
}

fn required_cursor<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::deserialize(deserializer)
}

pub struct LibraryApi {
    pub apis: Vec<Api>,
    pub owner_api: Api,
    pub library_id: String,
    pub owner_id: String,
}

impl LibraryApi {
    pub async fn references(&self, path: &str, recursive: bool) -> Result<References, ApiError> {
        let mut references = References::default();
        let mut cursor = None::<String>;
        let mut seen = std::collections::HashSet::new();
        loop {
            let mut body = json!({ "path": path, "recursive": recursive, "limit": 1000 });
            if let Some(cursor) = &cursor {
                body["cursor"] = json!(cursor);
            }
            let mut candidates = self.apis.iter().peekable();
            let page: Page = loop {
                let api = candidates
                    .next()
                    .ok_or_else(|| ApiError::Decode("no administrator API credentials".into()))?;
                match api.file_references(&self.library_id, body.clone()).await {
                    Err(ApiError::Status { status: 403, .. }) if candidates.peek().is_some() => {
                        continue;
                    }
                    result => break result?,
                }
            };
            let in_scope = |candidate: &str| {
                candidate == path
                    || recursive
                        && candidate.starts_with(&format!("{}/", path.trim_end_matches('/')))
            };
            if page
                .assets
                .iter()
                .any(|asset| !in_scope(&asset.original_path))
                || page
                    .sidecars
                    .iter()
                    .any(|sidecar| !in_scope(&sidecar.path) || sidecar.asset_id != sidecar.asset.id)
            {
                return Err(ApiError::Decode("out-of-scope file references".into()));
            }
            references.assets.extend(page.assets);
            references
                .sidecars
                .extend(page.sidecars.into_iter().map(|sidecar| {
                    (
                        Sidecar {
                            id: sidecar.id,
                            asset_id: sidecar.asset_id,
                            path: sidecar.path,
                        },
                        sidecar.asset,
                    )
                }));
            let Some(next) = page.next_cursor else { break };
            if next.is_empty() || !seen.insert(next.clone()) {
                return Err(ApiError::Decode(
                    "file reference pagination did not advance".into(),
                ));
            }
            cursor = Some(next);
        }
        Ok(references)
    }

    pub async fn asset_by_path(&self, path: &str) -> Result<Option<Asset>, ApiError> {
        let mut assets = self.managed_references(path, false).await?.assets;
        if assets.len() > 1 {
            return Err(ApiError::Decode(
                "multiple assets reference the same path".into(),
            ));
        }
        Ok(assets.pop())
    }

    pub async fn assets_under(&self, path: &str) -> Result<Vec<Asset>, ApiError> {
        Ok(self.managed_references(path, true).await?.assets)
    }

    pub async fn managed_references(
        &self,
        path: &str,
        recursive: bool,
    ) -> Result<References, ApiError> {
        let references = self.references(path, recursive).await?;
        if references
            .assets
            .iter()
            .chain(references.sidecars.iter().map(|(_, asset)| asset))
            .any(|asset| {
                asset.library_id.as_deref() != Some(&self.library_id)
                    || asset.owner_id != self.owner_id
            })
        {
            return Err(ApiError::Decode(
                "path is referenced by a different library or owner".into(),
            ));
        }
        Ok(references)
    }

    pub async fn asset_by_id(&self, id: &str) -> Result<Option<Asset>, ApiError> {
        match self.owner_api.asset(id).await {
            Ok(value) => {
                let mut value = value;
                value["stackId"] = value["stack"]["id"].clone();
                serde_json::from_value(value)
                    .map(Some)
                    .map_err(|error| ApiError::Decode(error.to_string()))
            }
            Err(ApiError::Status { status: 404, .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_json, header, method, path},
    };

    fn snapshot(id: &str, path: &str) -> serde_json::Value {
        json!({
            "id":id,"ownerId":"owner-1","libraryId":"library-1","originalPath":path,
            "livePhotoVideoId":null,"stackId":null,"duplicateId":null,"isTrashed":false
        })
    }

    fn api(server: &MockServer) -> LibraryApi {
        let api = Api::new(reqwest::Client::new(), &server.uri(), "key".into());
        LibraryApi {
            apis: vec![api.clone()],
            owner_api: api,
            library_id: "library-1".into(),
            owner_id: "owner-1".into(),
        }
    }

    #[tokio::test]
    async fn references_follow_every_page_and_keep_foreign_sidecar_identity() {
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/api/libraries/library-1/files/references"))
            .and(header("x-api-key","key"))
            .and(body_json(json!({"path":"/library/folder","recursive":true,"limit":1000})))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets":[snapshot("asset-1","/library/folder/a.jpg")],"sidecars":[],"nextCursor":"page-2"
            }))).expect(1).mount(&server).await;
        let mut foreign = snapshot("asset-2", "/other/original.jpg");
        foreign["ownerId"] = json!("foreign-owner");
        foreign["libraryId"] = json!("foreign-library");
        Mock::given(method("POST"))
            .and(path("/api/libraries/library-1/files/references"))
            .and(body_json(
                json!({"path":"/library/folder","recursive":true,"limit":1000,"cursor":"page-2"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets":[],"sidecars":[{"id":"sidecar-1","assetId":"asset-2",
                    "path":"/library/folder/a.xmp","asset":foreign}],"nextCursor":null
            })))
            .expect(1)
            .mount(&server)
            .await;
        let references = api(&server)
            .references("/library/folder", true)
            .await
            .unwrap();
        assert_eq!(references.assets.len(), 1);
        assert_eq!(references.sidecars[0].0.id, "sidecar-1");
        assert_eq!(references.sidecars[0].1.owner_id, "foreign-owner");
    }

    #[tokio::test]
    async fn unverified_reference_pages_are_errors_not_empty_results() {
        for body in [
            json!({"assets":[],"sidecars":[]}),
            json!({"assets":[snapshot("asset-1","/library/folder-sibling/a.jpg")],"sidecars":[],"nextCursor":null}),
            json!({"assets":[],"sidecars":[],"nextCursor":"repeated"}),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/libraries/library-1/files/references"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .mount(&server)
                .await;
            assert!(
                api(&server)
                    .references("/library/folder", true)
                    .await
                    .is_err()
            );
        }
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/libraries/library-1/files/references"))
            .respond_with(
                ResponseTemplate::new(409).set_body_json(json!({"message":"snapshot changed"})),
            )
            .mount(&server)
            .await;
        assert!(
            api(&server)
                .references("/library/folder", true)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn exact_asset_lookup_rejects_ambiguous_path_references() {
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/api/libraries/library-1/files/references"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets":[snapshot("asset-1","/library/a.jpg"),snapshot("asset-2","/library/a.jpg")],
                "sidecars":[],"nextCursor":null
            }))).mount(&server).await;
        assert!(api(&server).asset_by_path("/library/a.jpg").await.is_err());
    }

    #[tokio::test]
    async fn references_retry_forbidden_admins_but_foreign_assets_cannot_be_managed() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("x-api-key", "stale"))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;
        let mut foreign = snapshot("asset-1", "/library/a.jpg");
        foreign["ownerId"] = json!("foreign-owner");
        Mock::given(method("POST"))
            .and(header("x-api-key", "key"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets":[foreign],"sidecars":[],"nextCursor":null
            })))
            .expect(1)
            .mount(&server)
            .await;
        let mut api = api(&server);
        api.apis.insert(
            0,
            Api::new(reqwest::Client::new(), &server.uri(), "stale".into()),
        );
        assert!(api.asset_by_path("/library/a.jpg").await.is_err());
    }
}
