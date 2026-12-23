use actix_web::{HttpRequest, HttpResponse};
use kalamdb_auth::is_direct_localhost_request;
use kalamdb_commons::HealthCheckResponse;
use kalamdb_observability::SERVER_VERSION;

use crate::build_info::BUILD_DATE;
use serde_json::json;

pub(crate) async fn healthcheck_handler(req: HttpRequest) -> HttpResponse {
    if !is_direct_localhost_request(&req) {
        return HttpResponse::Forbidden().json(json!({
            "error": "Access denied. Health endpoint is localhost-only."
        }));
    }

    HttpResponse::Ok().json(HealthCheckResponse {
        status: "healthy".to_string(),
        version: SERVER_VERSION.to_string(),
        api_version: "v1".to_string(),
        build_date: Some(BUILD_DATE.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use actix_web::{body::to_bytes, http::StatusCode, test::TestRequest};
    use serde_json::Value;

    use super::healthcheck_handler;

    async fn execute_healthcheck(req: actix_web::HttpRequest) -> (StatusCode, Value) {
        let response = healthcheck_handler(req).await;
        let status = response.status();
        let body = to_bytes(response.into_body())
            .await
            .expect("healthcheck response body should be readable");
        let json = serde_json::from_slice(&body).expect("healthcheck response should be JSON");
        (status, json)
    }

    #[actix_rt::test]
    async fn healthcheck_allows_localhost_peer() {
        let request = TestRequest::default()
            .peer_addr(SocketAddr::from(([127, 0, 0, 1], 2900)))
            .to_http_request();

        let (status, body) = execute_healthcheck(request).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "healthy");
    }

    #[actix_rt::test]
    async fn healthcheck_rejects_remote_peer() {
        let request = TestRequest::default()
            .peer_addr(SocketAddr::from(([198, 51, 100, 8], 2900)))
            .to_http_request();

        let (status, body) = execute_healthcheck(request).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], "Access denied. Health endpoint is localhost-only.");
    }

    #[actix_rt::test]
    async fn healthcheck_rejects_spoofed_localhost_proxy_header() {
        let request = TestRequest::default()
            .insert_header(("X-Forwarded-For", "127.0.0.1"))
            .peer_addr(SocketAddr::from(([198, 51, 100, 8], 2900)))
            .to_http_request();

        let (status, body) = execute_healthcheck(request).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], "Access denied. Health endpoint is localhost-only.");
    }
    #[actix_rt::test]
    async fn healthcheck_rejects_forwarded_request_from_loopback_proxy() {
        let req = TestRequest::default()
            .insert_header(("X-Forwarded-For", "198.51.100.8"))
            .peer_addr(SocketAddr::from(([127, 0, 0, 1], 2900)))
            .to_http_request();
        let (status, body) = execute_healthcheck(req).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], "Access denied. Health endpoint is localhost-only.");
    }
}
