//! Calls of the annotation queue routes (`/v1/annotation-queues`, RFC 0017): queues of
//! traces that people review against a rubric. With authentication on, the server
//! answers them only to the tenant's owner (`policy_denied` otherwise).

use krusta_core::feedback::{
    AddEntriesRequest, AnnotationQueue, AssignRequest, CreateQueueRequest, QueueEntry,
    ReviewRequest, ReviewStatus,
};
use krusta_core::id::AnnotationQueueId;
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::PrincipalKey;
use krusta_core::trace::TraceId;
use krusta_core::{Error, Result};
use reqwest::Method;

use crate::{Client, page_query};

impl Client {
    /// `GET /v1/annotation-queues`: the queues of the caller's tenant, newest first.
    pub async fn list_queues(&self, page: &PageRequest) -> Result<Page<AnnotationQueue>> {
        let builder = self
            .request(Method::GET, "/v1/annotation-queues")
            .query(&page_query(page));
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/annotation-queues`: creates a queue and answers it, with the id and
    /// `created_at` the server set. The request is checked first, as the server checks it
    /// (`invalid_input`).
    pub async fn create_queue(&self, request: &CreateQueueRequest) -> Result<AnnotationQueue> {
        request.validate()?;
        let builder = self
            .request(Method::POST, "/v1/annotation-queues")
            .json(request);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/annotation-queues/{queue_id}`. `None` when it does not exist.
    pub async fn get_queue(&self, id: &AnnotationQueueId) -> Result<Option<AnnotationQueue>> {
        self.optional(self.request(Method::GET, &format!("/v1/annotation-queues/{id}")))
            .await
    }

    /// `DELETE /v1/annotation-queues/{queue_id}`: deletes the queue and its entries. The
    /// scores of its reviews stay.
    pub async fn delete_queue(&self, id: &AnnotationQueueId) -> Result<()> {
        self.send(self.request(Method::DELETE, &format!("/v1/annotation-queues/{id}")))
            .await?;
        Ok(())
    }

    /// `GET /v1/annotation-queues/{queue_id}/entries`: the queue's entries, oldest first,
    /// only those in `status` when given. `invalid_input` for
    /// [`ReviewStatus::Unknown`], which no entry can be asked by; `not_found` for an
    /// unknown queue.
    pub async fn list_queue_entries(
        &self,
        id: &AnnotationQueueId,
        status: Option<ReviewStatus>,
        page: &PageRequest,
    ) -> Result<Page<QueueEntry>> {
        let mut query = page_query(page);
        if let Some(status) = status {
            let name = status
                .as_str()
                .ok_or_else(|| Error::invalid_input("cannot list entries of an unknown status"))?;
            query.push(("status", name.to_owned()));
        }
        let builder = self
            .request(Method::GET, &format!("/v1/annotation-queues/{id}/entries"))
            .query(&query);
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/annotation-queues/{queue_id}/entries`: adds 1 to
    /// [`MAX_QUEUE_BATCH`](krusta_core::feedback::MAX_QUEUE_BATCH) traces (each at most
    /// once) as `needs_review`. Checked first, as the server checks it (`invalid_input`);
    /// `not_found` for an unknown queue.
    pub async fn add_queue_entries(
        &self,
        id: &AnnotationQueueId,
        request: &AddEntriesRequest,
    ) -> Result<()> {
        request.validate()?;
        let builder = self
            .request(Method::POST, &format!("/v1/annotation-queues/{id}/entries"))
            .json(request);
        self.send(builder).await?;
        Ok(())
    }

    /// `PUT /v1/annotation-queues/{queue_id}/entries/{trace_id}/assignee`: sets who should
    /// review the entry, or clears it with `None`. `not_found` when the queue is unknown or
    /// the trace is not in it.
    pub async fn assign_queue_entry(
        &self,
        id: &AnnotationQueueId,
        trace: &TraceId,
        to: Option<&PrincipalKey>,
    ) -> Result<()> {
        let path = format!("/v1/annotation-queues/{id}/entries/{trace}/assignee");
        let builder = self
            .request(Method::PUT, &path)
            .json(&AssignRequest::new(to.cloned()));
        self.send(builder).await?;
        Ok(())
    }

    /// `POST /v1/annotation-queues/{queue_id}/entries/{trace_id}/review`: the server checks
    /// the answers against the queue's rubric, writes one score per answer with the caller
    /// as reviewer (replacing the caller's earlier review of the entry), and answers the
    /// entry as stored. `not_found` when the queue is unknown or the trace is not in it;
    /// `invalid_input` when an answer does not fit the rubric or a required one is
    /// missing.
    pub async fn review_queue_entry(
        &self,
        id: &AnnotationQueueId,
        trace: &TraceId,
        review: &ReviewRequest,
    ) -> Result<QueueEntry> {
        let path = format!("/v1/annotation-queues/{id}/entries/{trace}/review");
        let builder = self.request(Method::POST, &path).json(review);
        self.json(self.send(builder).await?).await
    }
}
