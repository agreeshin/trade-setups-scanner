//! Developer preview: render a synthetic Telegram candle chart and a stitched
//! candle+expectancy example to /tmp. This is not a production data source; it
//! exists to inspect the visual language without a live market-data service.
use setups_analytics::candle_chart::{
    Candle, CandleChart, DivergenceOverlay, ImbalanceOverlay, RayOverlay, TriangleOverlay,
    render_png, stitch_vertical,
};

fn candle(index: i64, base: f64, volume: f64) -> Candle {
    let open = base;
    let close = base + if index % 4 == 0 { -1.2 } else { 1.1 };
    Candle {
        open_at: index * 900,
        close_at: index * 900 + 900,
        open,
        high: open.max(close) + 0.8,
        low: open.min(close) - 0.8,
        close,
        volume,
    }
}

fn main() {
    let mut candles = Vec::new();
    for index in 0..260i64 {
        let base = 42000.0 + (index as f64 * 0.11).sin() * 850.0 + index as f64 * 2.7;
        candles.push(candle(
            index,
            base,
            1200.0 + ((index % 23) as f64 * 37.0),
        ));
    }
    let chart = CandleChart {
        symbol: "BTCUSDT".into(),
        timeframe: "15m".into(),
        candles,
        rays: vec![RayOverlay {
            anchor_at: 30 * 900,
            price: 42900.0,
            ended_at: Some(150 * 900),
        }],
        imbalances: vec![ImbalanceOverlay {
            timeframe: "1h".into(),
            bullish: true,
            lower: 41400.0,
            upper: 41900.0,
            start_at: 50 * 900,
            end_at: None,
        }],
        divergences: vec![DivergenceOverlay {
            bullish: false,
            start_at: 70 * 900,
            end_at: Some(130 * 900),
            through_at: 130 * 900,
            price: 43100.0,
        }],
        triangles: vec![TriangleOverlay {
            id: "tri:preview".into(),
            timeframe: "15m".into(),
            direction: Some(true),
            start_at: 90 * 900,
            end_at: 210 * 900,
            upper_start: 43400.0,
            upper_end: 42900.0,
            lower_start: 42100.0,
            lower_end: 42600.0,
            touches: vec![(110 * 900, 43200.0, true), (140 * 900, 42300.0, false)],
            pole: Some((70 * 900, 43600.0, 90 * 900, 43400.0)),
        }],
    };
    let started = std::time::Instant::now();
    let png = render_png(&chart).expect("render");
    println!("render 260 candles: {} ms", started.elapsed().as_millis());
    std::fs::write("/tmp/telegram-candle-example.png", &png).expect("write");
    // Synthetic 900x320 expectancy-like band for the stitched preview.
    let mut expectancy = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut expectancy, 900, 320);
        encoder.set_color(png::ColorType::Rgb);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header().expect("header");
        let mut rgb = Vec::with_capacity(900 * 320 * 3);
        for y in 0..320 {
            for x in 0..900 {
                rgb.extend_from_slice(&[
                    18 + (x / 30) as u8,
                    19 + (y / 20) as u8,
                    20 + ((x + y) / 50) as u8,
                ]);
            }
        }
        writer.write_image_data(&rgb).expect("pixels");
    }
    let started = std::time::Instant::now();
    let stitched = stitch_vertical(&png, &expectancy).expect("stitch");
    println!("stitch: {} ms", started.elapsed().as_millis());
    std::fs::write("/tmp/telegram-candle-stitched-example.png", &stitched).expect("write");
    println!("wrote /tmp/telegram-candle-example.png ({} bytes)", png.len());
    println!("wrote /tmp/telegram-candle-stitched-example.png ({} bytes)", stitched.len());
}
