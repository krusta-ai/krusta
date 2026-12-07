//! Calls of the dataset routes (`/v1/datasets`, RFC 0017). With authentication on, the
//! server answers them only to the tenant's owner (`policy_denied` otherwise).

use krusta_core::dataset::{
    Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemFilter, ItemRevision, ItemWrite,
    ItemWriteResult, NewDataset, VersionInfo,
};
use krusta_core::id::{DatasetId, DatasetItemId};
use krusta_core::page::{Page, PageRequest};
use krusta_core::{Error, Result};
use reqwest::Method;
use reqwest::header::CONTENT_TYPE;

use crate::{Client, page_query};

impl Client {
    /// `GET /v1/datasets`: the datasets of the caller's tenant, by name.
    pub async fn list_datasets(&self, page: &PageRequest) -> Result<Page<Dataset>> {
        let builder = self
            .request(Method::GET, "/v1/datasets")
            .query(&page_query(page));
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/datasets`: creates a dataset. `conflict` when the name is taken.
    pub async fn create_dataset(&self, new: &NewDataset) -> Result<Dataset> {
        let builder = self.request(Method::POST, "/v1/datasets").json(new);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/datasets/{dataset_id}`. `None` when it does not exist.
    pub async fn get_dataset(&self, id: &DatasetId) -> Result<Option<Dataset>> {
        self.optional(self.request(Method::GET, &format!("/v1/datasets/{id}")))
            .await
    }

    /// `PATCH /v1/datasets/{dataset_id}`: changes the fields set in `patch`.
    pub async fn update_dataset(&self, id: &DatasetId, patch: &DatasetPatch) -> Result<Dataset> {
        let builder = self
            .request(Method::PATCH, &format!("/v1/datasets/{id}"))
            .json(patch);
        self.json(self.send(builder).await?).await
    }

    /// `DELETE /v1/datasets/{dataset_id}`: deletes the dataset, its items, their history
    /// and its versions. Succeeds when it did not exist.
    pub async fn delete_dataset(&self, id: &DatasetId) -> Result<()> {
        self.send(self.request(Method::DELETE, &format!("/v1/datasets/{id}")))
            .await?;
        Ok(())
    }

    /// `GET /v1/datasets/{dataset_id}/versions`: versions, newest first.
    pub async fn list_dataset_versions(
        &self,
        id: &DatasetId,
        page: &PageRequest,
    ) -> Result<Page<VersionInfo>> {
        let builder = self
            .request(Method::GET, &format!("/v1/datasets/{id}/versions"))
            .query(&page_query(page));
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/datasets/{dataset_id}/items`: the items as of `version` (latest when
    /// `None`) that match `filter`, by item id.
    pub async fn list_dataset_items(
        &self,
        id: &DatasetId,
        version: Option<DatasetVersion>,
        filter: &ItemFilter,
        page: &PageRequest,
    ) -> Result<Page<DatasetItem>> {
        let mut query = page_query(page);
        if let Some(version) = version {
            query.push(("version", version.to_string()));
        }
        if let Some(text) = &filter.text {
            query.push(("q", text.clone()));
        }
        if let Some(source) = filter.source {
            query.push(("source", source_name(source)?));
        }
        let builder = self
            .request(Method::GET, &format!("/v1/datasets/{id}/items"))
            .query(&query);
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/datasets/{dataset_id}/items`: applies `write` as one new version and
    /// returns it. The body (up to 64 MiB on the server) is serialized off the runtime,
    /// which is why the write is taken by value. A large upload may need a longer
    /// [`Client::with_request_timeout`].
    pub async fn write_dataset_items(
        &self,
        id: &DatasetId,
        write: ItemWrite,
    ) -> Result<DatasetVersion> {
        let body = tokio::task::spawn_blocking(move || serde_json::to_vec(&write))
            .await
            .map_err(|err| Error::internal("serializing a dataset write failed").with_source(err))?
            .map_err(|err| Error::internal("a dataset write did not serialize").with_source(err))?;
        let builder = self
            .request(Method::POST, &format!("/v1/datasets/{id}/items"))
            .header(CONTENT_TYPE, "application/json")
            .body(body);
        let result: ItemWriteResult = self.json(self.send(builder).await?).await?;
        Ok(result.version)
    }

    /// `GET /v1/datasets/{dataset_id}/items/{item_id}`: the item as of `version` (latest
    /// when `None`). `None` when the item, or the dataset, does not exist then.
    pub async fn get_dataset_item(
        &self,
        id: &DatasetId,
        item: &DatasetItemId,
        version: Option<DatasetVersion>,
    ) -> Result<Option<DatasetItem>> {
        let mut builder = self.request(Method::GET, &format!("/v1/datasets/{id}/items/{item}"));
        if let Some(version) = version {
            builder = builder.query(&[("version", version.get())]);
        }
        self.optional(builder).await
    }

    /// `GET /v1/datasets/{dataset_id}/items/{item_id}/history`: every revision of the
    /// item, oldest first.
    pub async fn dataset_item_history(
        &self,
        id: &DatasetId,
        item: &DatasetItemId,
        page: &PageRequest,
    ) -> Result<Page<ItemRevision>> {
        let builder = self
            .request(
                Method::GET,
                &format!("/v1/datasets/{id}/items/{item}/history"),
            )
            .query(&page_query(page));
        self.json(self.send(builder).await?).await
    }
}

/// The wire name of a source kind (`manual`, `trace`, `import`), as the query takes it.
fn source_name(source: krusta_core::dataset::ItemSourceKind) -> Result<String> {
    match serde_json::to_value(source) {
        Ok(serde_json::Value::String(name)) => Ok(name),
        Ok(other) => Err(Error::internal(format!(
            "a source kind serialized as {other}, not a string"
        ))),
        Err(err) => Err(Error::internal("a source kind did not serialize").with_source(err)),
    }
}
