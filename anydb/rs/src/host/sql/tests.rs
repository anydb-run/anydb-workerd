use super::*;

fn push_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

#[test]
fn bin_req_decodes_borrowed_slices_and_rejects_malformed() {
    let mut req = vec![BIN_VERSION_1, FLAG_KEEP_ROW | FLAG_IS_BATCH];
    req.extend_from_slice(&1_u32.to_le_bytes());
    push_str(&mut req, "SELECT $1");
    req.extend_from_slice(&6_u32.to_le_bytes());
    req.extend_from_slice(&[TAG_NULL, TAG_BOOL, 1, TAG_INT64]);
    req.extend_from_slice(&(-42_i64).to_le_bytes());
    req.push(TAG_FLOAT64);
    req.extend_from_slice(&3.5_f64.to_bits().to_le_bytes());
    req.push(TAG_TEXT);
    push_str(&mut req, "hello");
    req.push(TAG_BYTEA);
    req.extend_from_slice(&3_u32.to_le_bytes());
    req.extend_from_slice(&[0x00, 0x7f, 0xff]);
    {
        let (flags, cnt, reader) = read_bin_header(&req).unwrap();
        assert_eq!(flags, FLAG_KEEP_ROW | FLAG_IS_BATCH);
        let mut param_guard = take_sql_params();
        parse_bin_params(reader, cnt, &mut param_guard).unwrap();
        let mut stmt_guard = take_sql_stmts();
        build_stmt_refs(
            &param_guard.params,
            &param_guard.spans,
            &mut stmt_guard.stmts,
        );
        assert_eq!(stmt_guard.stmts[0].sql, "SELECT $1");
        let exp = [
            Datum::Null,
            Datum::Bool(true),
            Datum::Int8(-42),
            Datum::Float8(3.5),
            Datum::Text("hello"),
            Datum::Bytea(&[0, 127, 255]),
        ];
        assert_eq!(stmt_guard.stmts[0].param_li, &exp);
        for bad in [
            &[][..],
            &[2, 1, 1, 0, 0, 0],
            &[1, 0x80, 1, 0, 0, 0],
            &[1, 1, 0, 0, 0, 0],
            &[1, 1, 1, 0, 0, 0, 5, 0, 0, 0, b'a'],
            &[1, 1, 1, 0, 0, 0, 1, 0, 0, 0, b'q', 1, 0, 0, 0, 9],
            &[1, 1, 1, 0, 0, 0, 1, 0, 0, 0, b'q', 1, 0, 0, 0, 1, 2],
        ] {
            let mut pg = take_sql_params();
            let res = read_bin_header(bad).and_then(|(_, c, r)| parse_bin_params(r, c, &mut pg));
            assert!(res.is_err());
        }
    }
    req.push(0xaa);
    let (_, cnt2, r2) = read_bin_header(&req).unwrap();
    assert!(parse_bin_params(r2, cnt2, &mut take_sql_params()).is_err());
}

#[test]
fn bin_sink_streams_bytea_floats_and_none_format() {
    let mut sink = BinSqlSink::new(false);
    let cols = [
        ("b_hex", SqlType::Bytea),
        ("b_esc", SqlType::Bytea),
        ("f_nan", SqlType::Float8),
        ("f_inf", SqlType::Float8),
        ("f_ok", SqlType::Float8),
        ("flag", SqlType::Bool),
        ("num", SqlType::Int8),
        ("nil", SqlType::Text),
    ];
    sink.begin_stmt(&cols).unwrap();
    let tys: Vec<_> = cols.iter().map(|c| c.1).collect();
    let raw_cells: [Option<&[u8]>; 8] = [
        Some(b"\\x007fff"),
        Some(b"\\\\\\001\\377x"),
        Some(b"NaN"),
        Some(b"-Infinity"),
        Some(b"2.5"),
        Some(b"t"),
        Some(b"-99"),
        None,
    ];
    sink.push_slice_row(&raw_cells, &tys).unwrap();
    let meta = SqlMeta {
        changes: 3,
        last_row_id: Some(77),
        duration_us: 1500,
    };
    sink.end_stmt(meta).unwrap();
    sink.finish().unwrap();
    let mut r = BinSqlReader::new(&sink.out.0);
    assert_eq!(r.read_u8().unwrap(), 1);
    assert_eq!(r.read_u32_le().unwrap(), 1);
    assert_eq!(r.read_f64_le().unwrap(), 1.5);
    assert_eq!(r.read_i64_le().unwrap(), 3);
    assert_eq!(r.read_i64_le().unwrap(), 77);
    assert_eq!(r.read_u8().unwrap(), 1);
    assert_eq!(r.read_u32_le().unwrap(), 8);
    for (name, _) in cols {
        assert_eq!(r.read_len_str().unwrap(), name);
    }
    assert_eq!(r.read_u32_le().unwrap(), 1);
    let mut exp = Vec::from(&[TAG_BYTEA, 3, 0, 0, 0, 0, 127, 255][..]);
    exp.extend_from_slice(&[TAG_BYTEA, 4, 0, 0, 0, b'\\', 1, 255, b'x']);
    exp.extend_from_slice(&[TAG_NULL, TAG_NULL, TAG_FLOAT64]);
    exp.extend_from_slice(&2.5_f64.to_bits().to_le_bytes());
    exp.extend_from_slice(&[TAG_BOOL, 1, TAG_INT64]);
    exp.extend_from_slice(&(-99_i64).to_le_bytes());
    exp.push(TAG_NULL);
    assert_eq!(&sink.out.0[sink.out.0.len() - r.remaining()..], &exp);
    assert!(write_pg_bytea_raw(&mut Vec::new(), b"\\x0").is_err());
    assert!(write_pg_bytea_raw(&mut Vec::new(), b"\\9").is_err());
    let mut s2 = BinSqlSink::new(false);
    s2.begin_stmt(&[("a", SqlType::Bytea)]).unwrap();
    s2.push_flat_row(b"\\xab", &[(0, 4)], &[SqlType::Bytea])
        .unwrap();
    assert!(s2.out.0.ends_with(&[TAG_BYTEA, 1, 0, 0, 0, 0xab]));
    let mut none_sink = BinSqlSink::new(true);
    none_sink.begin_stmt(&[("x", SqlType::Int8)]).unwrap();
    none_sink.push_datum_row(&[Datum::Int8(123)]).unwrap();
    none_sink.end_stmt(SqlMeta::default()).unwrap();
    none_sink.finish().unwrap();
    assert_eq!(none_sink.out.0.len(), 43);
    assert_eq!(&none_sink.out.0[39..], &1_u32.to_le_bytes());
    let mut err_buf = Vec::new();
    write_bin_error(&mut err_buf, "boom");
    assert_eq!(&err_buf, &[0, 4, 0, 0, 0, b'b', b'o', b'o', b'm']);
    let mut zero_col = BinSqlSink::new(false);
    zero_col.begin_stmt(&[]).unwrap();
    assert!(zero_col.push_datum_row(&[Datum::Int8(1)]).is_err());
}

#[test]
fn bin_sink_large_buf_transfers_zero_copy_and_small_reuses_tls() {
    let mut small_sink = BinSqlSink::new(false);
    small_sink.begin_stmt(&[("x", SqlType::Text)]).unwrap();
    small_sink.push_datum_row(&[Datum::Text("ok")]).unwrap();
    small_sink.end_stmt(SqlMeta::default()).unwrap();
    small_sink.finish().unwrap();
    assert!(matches!(
        HostBody::from_vec_or_slice(&mut small_sink.out.0),
        HostBody::Borrowed(_)
    ));
    drop(small_sink);

    let mut large_sink = BinSqlSink::new(false);
    large_sink.begin_stmt(&[("big", SqlType::Text)]).unwrap();
    let payload = "x".repeat(5000);
    large_sink
        .push_datum_row(&[Datum::Text(&payload)])
        .unwrap();
    large_sink.end_stmt(SqlMeta::default()).unwrap();
    large_sink.finish().unwrap();
    assert!(matches!(
        HostBody::from_vec_or_slice(&mut large_sink.out.0),
        HostBody::OwnedVec(v) if v.len() > 5000
    ));
    assert!(large_sink.out.0.is_empty());
    drop(large_sink);

    let next_sink = BinSqlSink::new(false);
    assert!(next_sink.out.0.capacity() >= OUT_INIT_CAP);
}
