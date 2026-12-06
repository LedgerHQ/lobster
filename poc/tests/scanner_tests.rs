// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Imported from:
//! - `lobster.scanner.NonBlockingJsonScannerTest`
//! - `lobster.streams.ExtractObjectsTest`
//! - `lobster.streams.DecodeLargeScalarTest`

use bytes::Bytes;
use futures_util::StreamExt;
use lobster_rs::model::{ProxyError, RequestId, ResponseFrame, Shape};
use lobster_rs::streams::{decode, encode, ByteStream};

async fn scan(json: &str) -> Result<Vec<ResponseFrame>, ProxyError> {
    let bytes = Bytes::copy_from_slice(json.as_bytes());
    let input: ByteStream = Box::pin(futures_util::stream::once(async move { Ok(bytes) }));
    let mut frames = decode(input);
    let mut out = Vec::new();
    while let Some(item) = frames.next().await {
        out.push(item?);
    }
    Ok(out)
}

async fn scan_chunks(chunks: &[&str]) -> Result<Vec<ResponseFrame>, ProxyError> {
    let owned: Vec<Result<Bytes, ProxyError>> = chunks
        .iter()
        .map(|c| Ok(Bytes::copy_from_slice(c.as_bytes())))
        .collect();
    let input: ByteStream = Box::pin(futures_util::stream::iter(owned));
    let mut frames = decode(input);
    let mut out = Vec::new();
    while let Some(item) = frames.next().await {
        out.push(item?);
    }
    Ok(out)
}

async fn scan_chunked(json: &str, chunk_size: usize) -> Result<Vec<ResponseFrame>, ProxyError> {
    let owned: Vec<Result<Bytes, ProxyError>> = json
        .as_bytes()
        .chunks(chunk_size)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    let input: ByteStream = Box::pin(futures_util::stream::iter(owned));
    let mut frames = decode(input);
    let mut out = Vec::new();
    while let Some(item) = frames.next().await {
        out.push(item?);
    }
    Ok(out)
}

fn object_count(frames: &[ResponseFrame]) -> usize {
    frames
        .iter()
        .filter(|f| matches!(f, ResponseFrame::BodyEnd { .. } | ResponseFrame::ErrorBodyEnd { .. }))
        .count()
}

fn ids(frames: &[ResponseFrame]) -> Vec<Option<RequestId>> {
    frames
        .iter()
        .filter_map(|f| match f {
            ResponseFrame::BodyEnd { id, .. } | ResponseFrame::ErrorBodyEnd { id, .. } => {
                Some(id.as_ref().map(|c| c.value.clone()))
            }
            _ => None,
        })
        .collect()
}

fn raw_bytes_of(frames: &[ResponseFrame]) -> String {
    let bytes: Vec<u8> = frames.iter().flat_map(|f| f.bytes().iter().copied()).collect();
    String::from_utf8(bytes).unwrap()
}

fn id_slices(frames: &[ResponseFrame]) -> Vec<String> {
    let mut groups: Vec<Vec<&ResponseFrame>> = Vec::new();
    let mut current = Vec::new();
    for f in frames {
        current.push(f);
        if matches!(f, ResponseFrame::BodyEnd { .. } | ResponseFrame::ErrorBodyEnd { .. }) {
            groups.push(std::mem::take(&mut current));
        }
    }
    groups
        .into_iter()
        .filter_map(|group| {
            let combined: Vec<u8> = group.iter().flat_map(|f| f.bytes().iter().copied()).collect();
            let ctx = group.iter().find_map(|f| match f {
                ResponseFrame::BodyEnd { id: Some(c), .. }
                | ResponseFrame::ErrorBodyEnd { id: Some(c), .. } => Some(c),
                _ => None,
            })?;
            Some(String::from_utf8(combined[ctx.from..ctx.to].to_vec()).unwrap())
        })
        .collect()
}

fn ok(id: i64, result: &str) -> String {
    format!(r#"{{"id":{id},"result":{result},"jsonrpc":"2.0"}}"#)
}

fn err_resp(id: i64) -> String {
    format!(r#"{{"id":{id},"error":{{"code":-1,"message":"fail"}},"jsonrpc":"2.0"}}"#)
}

#[tokio::test]
async fn empty_and_whitespace_streams_produce_no_objects() {
    assert_eq!(object_count(&scan("").await.unwrap()), 0);
    assert_eq!(object_count(&scan("   \n\t  ").await.unwrap()), 0);
}

#[tokio::test]
async fn single_success_and_error_responses() {
    let f = scan(&ok(1, "\"ok\"")).await.unwrap();
    assert_eq!(object_count(&f), 1);
    assert_eq!(ids(&f), vec![Some(RequestId::Num(1))]);
    assert!(!f.iter().any(ResponseFrame::is_error));
    assert_eq!(id_slices(&f), vec!["\"id\":1"]);

    let e = scan(&err_resp(1)).await.unwrap();
    assert_eq!(object_count(&e), 1);
    assert_eq!(ids(&e), vec![Some(RequestId::Num(1))]);
    assert!(e.iter().any(ResponseFrame::is_error));
}

#[tokio::test]
async fn string_id_and_unknown_fields() {
    let f = scan(r#"{"id":"test-123","result":"success","extra":"ignored","jsonrpc":"2.0"}"#)
        .await
        .unwrap();
    assert_eq!(object_count(&f), 1);
    assert_eq!(ids(&f), vec![Some(RequestId::Txt("test-123".into()))]);
    assert_eq!(id_slices(&f), vec![r#""id":"test-123""#]);
}

#[tokio::test]
async fn multiple_objects_concatenated_and_whitespace_separated() {
    let f = scan(&(ok(1, "\"a\"") + &ok(2, "\"b\""))).await.unwrap();
    assert_eq!(object_count(&f), 2);
    assert_eq!(ids(&f), vec![Some(RequestId::Num(1)), Some(RequestId::Num(2))]);

    let f3 = scan(&format!("{} {} {}", ok(1, "\"a\""), ok(2, "\"b\""), err_resp(3)))
        .await
        .unwrap();
    assert_eq!(object_count(&f3), 3);
    assert_eq!(
        ids(&f3),
        vec![
            Some(RequestId::Num(1)),
            Some(RequestId::Num(2)),
            Some(RequestId::Num(3))
        ]
    );
}

#[tokio::test]
async fn chunked_1_2_and_3_byte_boundaries() {
    let f2 = scan_chunked(&ok(42, "\"ok\""), 2).await.unwrap();
    assert_eq!(object_count(&f2), 1);
    assert_eq!(ids(&f2), vec![Some(RequestId::Num(42))]);
    assert_eq!(id_slices(&f2), vec!["\"id\":42"]);

    let f1 = scan_chunked(&ok(7, "\"ok\""), 1).await.unwrap();
    assert_eq!(object_count(&f1), 1);
    assert_eq!(ids(&f1), vec![Some(RequestId::Num(7))]);

    let fm = scan_chunked(&(ok(1, "\"a\"") + &ok(2, "\"b\"")), 3).await.unwrap();
    assert_eq!(object_count(&fm), 2);
    assert_eq!(ids(&fm), vec![Some(RequestId::Num(1)), Some(RequestId::Num(2))]);
}

#[tokio::test]
async fn nested_objects_and_arrays_do_not_split_parent() {
    let f = scan(r#"{"id":1,"result":{"a":[{"b":{"c":[1,2,3]}}]},"jsonrpc":"2.0"}"#)
        .await
        .unwrap();
    assert_eq!(object_count(&f), 1);
    assert_eq!(ids(&f), vec![Some(RequestId::Num(1))]);
    assert!(!f.iter().any(ResponseFrame::is_error));
}

#[tokio::test]
async fn null_result_is_error_and_null_error_with_result_is_success() {
    let f1 = scan(r#"{"id":1,"result":null,"jsonrpc":"2.0"}"#).await.unwrap();
    assert!(f1.iter().any(ResponseFrame::is_error));
    assert_eq!(ids(&f1), vec![Some(RequestId::Num(1))]);

    let f2 = scan(r#"{"id":1,"error":null,"result":"ok","jsonrpc":"2.0"}"#)
        .await
        .unwrap();
    assert!(!f2.iter().any(ResponseFrame::is_error));
    assert_eq!(ids(&f2), vec![Some(RequestId::Num(1))]);
}

#[tokio::test]
async fn missing_result_and_error_emits_error_frame() {
    let f = scan(r#"{"id":1,"jsonrpc":"2.0"}"#).await.unwrap();
    assert!(f.iter().any(ResponseFrame::is_error));
    assert_eq!(ids(&f), vec![Some(RequestId::Num(1))]);
}

#[tokio::test]
async fn batch_array_is_transparently_unwrapped_and_reencoded() {
    let raw = r#"[{"id":1,"result":"a","jsonrpc":"2.0"},{"id":2,"result":"b","jsonrpc":"2.0"}]"#;
    let frames = scan(raw).await.unwrap();
    assert_eq!(object_count(&frames), 2);
    assert_eq!(ids(&frames), vec![Some(RequestId::Num(1)), Some(RequestId::Num(2))]);

    let frame_stream = Box::pin(futures_util::stream::iter(frames.into_iter().map(Ok)));
    let encoded: Vec<u8> = encode(Shape::Multiple, frame_stream)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flat_map(|r| r.unwrap().to_vec())
        .collect();
    let parsed: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(parsed.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn large_string_result_streams_before_closing_quote() {
    let parts = [
        r#"{"jsonrpc":"2.0","id":1,"result":"0xab"#,
        "abababab",
        r#"ab"}"#,
    ];
    let out = scan_chunks(&parts).await.unwrap();
    assert_eq!(out.len(), 3, "expected Header, Body, BodyEnd; got {out:?}");
    assert!(matches!(out[0], ResponseFrame::Header { .. }));
    assert!(matches!(out[1], ResponseFrame::Body { .. }));
    assert!(matches!(
        out[2],
        ResponseFrame::BodyEnd { id: Some(ref ctx), .. } if ctx.value == RequestId::Num(1)
    ));
    assert_eq!(raw_bytes_of(&out), parts.concat());
}

#[tokio::test]
async fn null_result_cut_inside_literal_stays_error() {
    let out = scan_chunks(&[r#"{"jsonrpc":"2.0","id":2,"result":nu"#, r#"ll}"#])
        .await
        .unwrap();
    assert!(!out.is_empty() && out.iter().all(ResponseFrame::is_error));
}

#[tokio::test]
async fn deeply_nested_500_levels_spills_cleanly_to_heap() {
    let depth = 500;
    let mut json = String::from(r#"{"jsonrpc":"2.0","id":77,"result":"#);
    for _ in 0..depth {
        json.push_str(r#"{"a":"#);
    }
    json.push_str("1");
    for _ in 0..depth {
        json.push('}');
    }
    json.push('}');

    let f = scan(&json).await.unwrap();
    assert_eq!(object_count(&f), 1);
    assert_eq!(ids(&f), vec![Some(RequestId::Num(77))]);
    assert!(!f.iter().any(ResponseFrame::is_error));
    assert_eq!(raw_bytes_of(&f), json);
}

#[tokio::test]
async fn string_result_waiting_for_quote_succeeds() {
    let out = scan_chunks(&[r#"{"jsonrpc":"2.0","id":3,"result":"#, r#" "abc"}"#])
        .await
        .unwrap();
    assert!(matches!(
        out.last(),
        Some(ResponseFrame::BodyEnd { id: Some(ctx), .. }) if ctx.value == RequestId::Num(3)
    ));
}
