use serde::Deserialize;
use serde_json::{Value, json};

// Request and response schemas migrated from the TypeBox v1 contract.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    path: String,
    method: String,
    description: Option<String>,
    #[serde(default)]
    parameters: Vec<Value>,
    body: Option<Value>,
    responses: serde_json::Map<String, Value>,
}

pub fn document() -> serde_json::Result<Value> {
    let operations: Vec<Operation> = serde_json::from_str(include_str!("operations.json"))?;
    let mut doc = json!({"openapi":"3.0.3","info":{"title":"Market Data Service API","version":env!("CARGO_PKG_VERSION"),
        "description":"Unix time in seconds unless suffixed Ms. Decimal prices and volumes are strings. Example: GET /v1/candles?instrumentId=1&fromUnix=1717153200&toUnix=1717156800"},
        "components":{"securitySchemes":{"apiKey":{"type":"apiKey","in":"header","name":"x-api-key"}}},"paths":{}});
    let binary = json!({"application/octet-stream":{"schema":{"type":"string","format":"binary"}}});
    let error =
        json!({"type":"object","required":["error"],"properties":{"error":{"type":"string"}}});
    for mut op in operations {
        let mut item = json!({"responses":{}});
        if let Some(text) = op.description {
            item["description"] = json!(text);
        }
        if op.path.starts_with("/v1/") {
            item["security"] = json!([{"apiKey":[]}]);
            op.responses.insert("401".into(), error.clone());
        }
        if let Some(body) = op.body {
            item["requestBody"] =
                json!({"required":true,"content":{"application/json":{"schema":body}}});
        }
        match (op.method.as_str(), op.path.as_str()) {
            ("get", "/v1/admin/backup") => {
                item["responses"]["200"] =
                    json!({"description":"TSB V1 PostgreSQL backup","content":binary})
            }
            ("post", "/v1/admin/restore") => {
                op.parameters.push(json!({"name":"x-restore-confirmation","in":"header","required":true,"schema":{"type":"string","enum":["RESTORE market-data"]}}));
                item["requestBody"] = json!({"required":true,"content":binary});
                op.responses.insert("202".into(),json!({"type":"object","required":["status","scope","restartRequired","manifest"],"properties":{"status":{"type":"string","enum":["staged"]},"scope":{"type":"string","enum":["market-data"]},"restartRequired":{"type":"boolean"},"manifest":{"type":"object"}}}));
                for code in ["400", "409", "413", "507"] {
                    op.responses.insert(code.into(), error.clone());
                }
            }
            ("get", "/v1/chart/live") => {
                let mut minute =
                    json!({"type":"object","properties":{"confirmed":{"type":"boolean"}}});
                for k in ["openAt", "closeAt", "sourceAtMs", "receivedAtMs"] {
                    minute["properties"][k] = json!({"type":"integer"});
                }
                for k in ["open", "high", "low", "close", "volume", "turnover"] {
                    minute["properties"][k] = json!({"type":"string"});
                }
                op.responses.insert("200".into(),json!({"type":"object","required":["instrumentId","status","minutes"],"properties":{"version":{"type":"integer"},"instrumentId":{"type":"integer"},"epoch":{"type":"string"},"revision":{"type":"string"},"checkedAtMs":{"type":"integer"},"status":{"type":"string"},"reason":{"type":"string","nullable":true},"minutes":{"type":"array","maxItems":10,"items":minute}}}));
            }
            ("get", "/v1/aggregates/live") => {
                op.responses.insert("200".into(),json!({"type":"object","required":["items","checkedAt","timeframes"],"properties":{"version":{"type":"integer"},"control":{"type":"string"},"checkedAt":{"type":"string","format":"date-time"},"timeframes":{"type":"array","items":{"type":"string"}},"nextAfterInstrumentId":{"type":"integer","nullable":true},"catchupCapacity":{"type":"object"},"items":{"type":"array","items":{"type":"object","properties":{"instrumentId":{"type":"integer"},"symbol":{"type":"string"},"rawEnabled":{"type":"boolean"},"rawWaiting":{"type":"boolean"},"job":{"type":"object","nullable":true},"timeframes":{"type":"array","items":{"type":"object"}}}}}}}));
            }
            _ => {}
        }
        if !op.parameters.is_empty() {
            item["parameters"] = json!(op.parameters);
        }
        for (code, schema) in op.responses {
            let description = axum::http::StatusCode::from_bytes(code.as_bytes())
                .unwrap()
                .canonical_reason()
                .unwrap_or("Response");
            item["responses"][code] =
                json!({"description":description,"content":{"application/json":{"schema":schema}}});
        }
        assert!(doc["paths"][&op.path][&op.method].is_null());
        doc["paths"][op.path][op.method] = item;
    }
    Ok(doc)
}

#[test]
fn contract() {
    let d = document().unwrap();
    let mut count = 0;
    for (path, methods) in d["paths"].as_object().unwrap() {
        for op in methods.as_object().unwrap().values() {
            count += 1;
            assert_eq!(path.starts_with("/v1/"), op.get("security").is_some());
            assert!(
                op["responses"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .any(|k| k != "401"),
                "{path}"
            );
        }
    }
    assert_eq!(count, 39);
    assert!(d["paths"]["/v1/admin/restore"]["post"]["responses"]["202"].is_object());
}
