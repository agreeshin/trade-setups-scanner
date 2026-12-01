use super::*;

#[tokio::test]
async fn objects_use_geometry_at_as_of_while_events_use_viewport_availability() {
    let highs = ["1", "5", "1", "2", "1", "1", "1", "1", "1", "6"];
    let f = fixture(
        highs
            .iter()
            .enumerate()
            .map(|(i, high)| candle(i as i64 * 60, high, "1"))
            .collect(),
        vec![],
        0,
    )
    .await;
    // The peak is in the viewport, but its right confirmation is not known yet.
    let (status, before) = request(&f, body("1m", 60, 120, 120, vec![pivot()])).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert!(
        before["instances"][0]["objects"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Historical geometry becomes known later; do not smuggle the later
    // confirmation into the earlier viewport's causal event interval.
    let (status, confirmed) = request(&f, body("1m", 60, 120, 180, vec![pivot()])).await;
    assert_eq!(status, StatusCode::OK, "{confirmed}");
    let ray = &confirmed["instances"][0]["objects"][0];
    assert_eq!(ray["anchorAt"], 60);
    assert_eq!(ray["availableAt"], 180);
    assert!(ray["endedAt"].is_null());
    assert!(
        confirmed["instances"][0]["events"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let (_, spanning_open) = request(&f, body("1m", 180, 300, 540, vec![pivot()])).await;
    let ray = spanning_open["instances"][0]["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["anchorAt"] == 60)
        .unwrap();
    assert!(ray["endedAt"].is_null());
    assert_eq!(ray["activeAtFrom"], true);

    // Both end coordinates are outside the viewport, but the now-known full
    // lifecycle intersects it. End knowledge comes only from the admitted close.
    let (_, spanning_ended) = request(&f, body("1m", 180, 300, 600, vec![pivot()])).await;
    let ray = spanning_ended["instances"][0]["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["anchorAt"] == 60)
        .unwrap();
    assert_eq!(ray["endedAt"], 540);
    assert_eq!(ray["endAvailableAt"], 600);
    assert_eq!(ray["activeAtFrom"], true);
    assert!(
        spanning_ended["instances"][0]["events"]
            .as_array()
            .unwrap()
            .iter()
            .all(|event| {
                let at = event["availableAt"].as_i64().unwrap();
                (180..300).contains(&at)
            })
    );

    // [anchor,end) does not intersect a viewport starting at the end itself.
    let (_, outside) = request(&f, body("1m", 540, 600, 600, vec![pivot()])).await;
    assert!(
        !outside["instances"][0]["objects"]
            .as_array()
            .unwrap()
            .iter()
            .any(|ray| ray["anchorAt"] == 60)
    );
}
