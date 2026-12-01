//! Personal workspace operations share chart authentication and admission, but
//! never access market-data, collection controls, cart, replay or live runtime.
use super::{ChartError, ChartState};
use crate::replay::guard_auth;
use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use setups_db::chart_workspace::{self as db, Error, Workspace};
use std::sync::Arc;

// SessionAuth currently authenticates the platform's single admin principal,
// including all configured keys and browser sessions. Never derive ownership
// from a caller-controlled header, cookie nonce, instrument or body field.
const OWNER: &str = "admin";

fn response(result: Result<Workspace, Error>) -> Response {
    match result {
        Ok(workspace) => ([("cache-control", "no-store")], Json(workspace)).into_response(),
        Err(Error::Invalid(code)) => ChartError::invalid(code).into_response(),
        Err(Error::Conflict) => {
            ChartError(StatusCode::CONFLICT, "chart_workspace_conflict").into_response()
        }
        Err(Error::Database(error)) => {
            // Database errors can contain row values; log only a bounded class.
            let cause = match error {
                setups_db::DbError::Json(_) => "invalid_stored_workspace",
                setups_db::DbError::Sqlx(sqlx::Error::PoolTimedOut) => "pool_timeout",
                setups_db::DbError::Sqlx(sqlx::Error::PoolClosed) => "pool_closed",
                setups_db::DbError::Sqlx(sqlx::Error::Database(_)) => "database_query",
                setups_db::DbError::Sqlx(_) => "database_transport_or_decode",
            };
            eprintln!("chart workspace failed code=chart_workspace_unavailable cause={cause}");
            ChartError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "chart_workspace_unavailable",
            )
            .into_response()
        }
    }
}

pub(super) async fn get(State(state): State<Arc<ChartState>>, headers: HeaderMap) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, false) {
        return response;
    }
    let Ok(_permit) = state.requests.try_acquire() else {
        return ChartError(StatusCode::TOO_MANY_REQUESTS, "chart_busy").into_response();
    };
    response(db::get(&state.pool, OWNER).await)
}

pub(super) async fn patch(
    State(state): State<Arc<ChartState>>,
    headers: HeaderMap,
    body: Result<Json<serde_json::Value>, JsonRejection>,
) -> Response {
    if let Err(response) = guard_auth(&state.auth, &headers, true) {
        return response;
    }
    let patch = match body {
        Ok(Json(value)) => match db::Patch::parse(value) {
            Ok(patch) => patch,
            Err(error) => return response(Err(error)),
        },
        Err(error) => {
            return ChartError(
                if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::BAD_REQUEST
                },
                "invalid_chart_workspace_request",
            )
            .into_response();
        }
    };
    if let Err(error) = patch.validate() {
        return response(Err(error));
    }
    let Ok(_permit) = state.requests.try_acquire() else {
        return ChartError(StatusCode::TOO_MANY_REQUESTS, "chart_busy").into_response();
    };
    response(db::patch(&state.pool, OWNER, patch).await)
}
