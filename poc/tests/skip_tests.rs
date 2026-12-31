// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

use lobster_rs::model::RequestId;
use lobster_rs::scanner::{ContinueState, CutResult, ScanSession};
use simd_json_scanner::{JsonEvent, JsonParser, ParserError};

// Compare the cursor, stream offset and nesting depth at every read boundary,
// including the point where a malformed value fails.
fn trace(
    input: &[u8],
    size: usize,
    skip: bool,
) -> (Vec<(usize, usize, usize)>, Option<ParserError>) {
    let mut parser = JsonParser::new();
    let mut trace = Vec::new();
    let mut depth = 1;
    assert_eq!(
        parser.next_event(b"[", &mut 0),
        Ok(Some(JsonEvent::StartArray))
    );
    for chunk in input.chunks(size).chain([&[][..]]) {
        if chunk.is_empty() {
            parser.finish();
        }
        let mut cursor = 0;
        let result = if skip {
            parser.skip_container(chunk, &mut cursor, depth)
        } else {
            loop {
                match parser.next_event(chunk, &mut cursor) {
                    Ok(Some(JsonEvent::StartArray | JsonEvent::StartObject)) => depth += 1,
                    Ok(Some(JsonEvent::EndArray | JsonEvent::EndObject)) => {
                        depth -= 1;
                        if depth == 0 {
                            break Ok(0);
                        }
                    }
                    Ok(None | Some(JsonEvent::NeedMoreInput)) => break Ok(depth),
                    Ok(_) => {}
                    Err(e) => break Err(e),
                }
            }
        };
        trace.push((
            cursor,
            parser.parsed_bytes(),
            result.as_ref().copied().unwrap_or(0),
        ));
        match result {
            Err(e) => return (trace, Some(e)),
            Ok(0) => return (trace, None),
            Ok(n) => depth = n,
        }
    }
    panic!("neither completion nor EOF error")
}

#[test]
fn skipping_matches_events_across_chunks_and_errors() {
    for tail in [
        r#"{"id":[true,false,null,-1.5e+2],"x":"\\\"}]"}],trailing"#,
        " \t{\r\n \"é\" : [ \"\", {}, [] ] } \n ],trailing",
        r#""a",{"broken":truX}]"#,
        r#"{"key"::[] }]"#,
        r#"[{"x":1]]"#,
        r#""unterminated\"#,
        r#"{"key":[1,2"#,
        r#"{"key":fal"#,
        r#"{"key":"unfinished"#,
        r#"null,@"#,
    ] {
        for pad in 0..64 {
            let input = format!(r#""{}\"\\","short",{tail}"#, "x".repeat(pad));
            for size in [1, 3, 63, 64, 65, input.len()] {
                let bytes = input.as_bytes();
                assert_eq!(
                    trace(bytes, size, true),
                    trace(bytes, size, false),
                    "{input} / {size}"
                );
            }
        }
    }
}

#[test]
fn nested_values_leave_the_next_batch_member_untouched() {
    let first = r#"{"result":{"id":"inner","a":[true,2]},"id":"first"}"#;
    let second = r#"{"id":2,"result":[1,2]}"#;
    let json = format!("[{first}, {second}]");
    let mut session = ScanSession::new();
    let mut cursor = 0;
    let mut cut = || session.compute_cut(ContinueState::initial(), json.as_bytes(), &mut cursor);
    assert!(matches!(cut(), CutResult::TopLevelArray { at: 1 }));
    for (expected, id) in [
        (first, RequestId::Txt("first".into())),
        (second, RequestId::Num(2)),
    ] {
        let CutResult::Done {
            object_start_at,
            object_end_at,
            acc,
        } = cut()
        else {
            panic!("missing {expected}");
        };
        assert_eq!(&json[object_start_at..object_end_at], expected);
        assert_eq!(acc.id.unwrap().value, id);
    }
    assert!(matches!(cut(), CutResult::TopLevelArray { at } if at == json.len()));
    assert_eq!(cursor, json.len());
    assert_eq!(session.parsed_bytes(), json.len());
}

#[test]
fn resumes_envelope_after_result_and_error_data_at_every_split() {
    for (json, is_error) in [
        (r#"{"result":"a\"}\\\"b","id":42}"#, false),
        (
            r#"{"result":[{"id":5,"a":"\"}]"},[true,1]],"id":42}"#,
            false,
        ),
        (
            r#"{"error":{"data":{"code":4,"message":"inner"},"code":-1,"message":"outer"},"id":42}"#,
            true,
        ),
    ] {
        for split in 1..json.len() {
            let mut session = ScanSession::new();
            let (head, tail) = json.as_bytes().split_at(split);
            let mut cursor = 0;
            let CutResult::Continue(state) =
                session.compute_cut(ContinueState::initial(), head, &mut cursor)
            else {
                panic!("unexpected cut at {split}");
            };
            assert_eq!(cursor, split);
            session.reset_chunk_base();
            cursor = 0;
            let CutResult::Done {
                acc, object_end_at, ..
            } = session.compute_cut(state.with_reset_chunk_offset(), tail, &mut cursor)
            else {
                panic!("incomplete after split {split}");
            };
            assert_eq!((cursor, object_end_at), (tail.len(), tail.len()));
            let id = acc.id.unwrap();
            assert_eq!(id.value, RequestId::Num(42));
            assert_eq!(&json[id.from..id.to], r#""id":42"#);
            assert_eq!(acc.error_code, is_error.then_some(-1));
            assert_eq!(acc.error_message.as_deref(), is_error.then_some("outer"));
            assert_eq!(acc.result_non_null, (!is_error).then_some(true));
        }
    }
}
