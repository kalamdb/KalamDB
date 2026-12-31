use actix_web::{
    http::{header::CONTENT_TYPE, StatusCode},
    HttpResponse,
};
use bytes::Bytes;

#[derive(Clone)]
pub(super) struct StoredResponse {
    pub status: u16,
    pub content_type: &'static str,
    pub body: Bytes,
}

impl StoredResponse {
    pub(super) fn into_response(self) -> HttpResponse {
        HttpResponse::build(StatusCode::from_u16(self.status).unwrap_or(StatusCode::OK))
            .insert_header((CONTENT_TYPE, self.content_type))
            .body(self.body)
    }
}
