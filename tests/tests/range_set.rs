// Copyright (c) 2023-2026 ParadeDB, Inc.
//
// This file is part of ParadeDB - Postgres for Search and Analytics
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

//! Tests of the pushdown of `bigint_field <@ int8multirange` into one range set query.

use pretty_assertions::assert_eq;
use rstest::*;
use sqlx::PgConnection;
use tests::fixtures::*;

const MULTIRANGES: &[&str] = &[
    "{}",
    "{[-1000,1000)}",
    "{[-50000,-40000),[-100,100),[20000,20001)}",
    "{[0,10),[10,20)}",
    "{(,-45000)}",
    "{[45000,)}",
    "{(,)}",
    "{(,-9223372036854775807),[9223372036854775806,)}",
    "{[60000,70000),[80000,90000)}",
    "{[7,8),[13,14),[-3,-2)}",
];

fn setup(conn: &mut PgConnection) {
    r#"
    CREATE TABLE range_set_test (id bigint PRIMARY KEY, dn bigint, body text);
    INSERT INTO range_set_test
    SELECT i,
           CASE WHEN i % 97 = 0 THEN NULL ELSE ((i::bigint * 7919) % 100000) - 50000 END,
           'word' || (i % 10)
    FROM generate_series(1, 20000) i;
    INSERT INTO range_set_test VALUES
        (30001, -9223372036854775808, 'word1'),
        (30002, 9223372036854775807, 'word1'),
        (30003, 0, 'word1');
    CREATE INDEX range_set_test_idx ON range_set_test USING paradedb (id, body, dn);
    "#
    .execute(conn);
}

/// The count that PostgreSQL computes itself.
fn postgres_count(conn: &mut PgConnection, predicate: &str) -> i64 {
    "SET paradedb.enable_custom_scan = off".execute(conn);
    let (count,) = format!("SELECT count(*) FROM range_set_test WHERE {predicate}")
        .fetch_one::<(i64,)>(conn);
    "RESET paradedb.enable_custom_scan".execute(conn);
    count
}

fn pushdown_count(conn: &mut PgConnection, predicate: &str) -> i64 {
    let (count,) = format!(
        "SELECT count(*) FROM range_set_test WHERE id @@@ pdb.all() AND {predicate}"
    )
    .fetch_one::<(i64,)>(conn);
    count
}

fn tantivy_query(conn: &mut PgConnection, predicate: &str) -> String {
    let plan: Vec<(String,)> = format!(
        "EXPLAIN (COSTS OFF) SELECT count(*) FROM range_set_test \
         WHERE id @@@ pdb.all() AND {predicate}"
    )
    .fetch(conn);
    plan.into_iter()
        .map(|(line,)| line)
        .find(|line| line.contains("Tantivy Query"))
        .unwrap_or_default()
}

#[rstest]
fn range_set_matches_postgres(mut conn: PgConnection) {
    setup(&mut conn);
    for multirange in MULTIRANGES {
        for predicate in [
            format!("dn <@ '{multirange}'::int8multirange"),
            format!("dn <@ (SELECT '{multirange}'::int8multirange)"),
            format!("NOT (dn <@ '{multirange}'::int8multirange)"),
            format!("NOT (dn <@ (SELECT '{multirange}'::int8multirange))"),
            format!("dn @@@ pdb.range_set('{multirange}'::int8multirange)"),
        ] {
            assert_eq!(
                pushdown_count(&mut conn, &predicate),
                postgres_count(&mut conn, &predicate),
                "{predicate}"
            );
        }
    }
}

#[rstest]
fn range_set_null_multirange(mut conn: PgConnection) {
    setup(&mut conn);
    for predicate in [
        "dn <@ (SELECT NULL::int8multirange)",
        "NOT (dn <@ (SELECT NULL::int8multirange))",
        "dn <@ NULL::int8multirange",
        "NOT (dn <@ NULL::int8multirange)",
    ] {
        assert_eq!(pushdown_count(&mut conn, predicate), 0, "{predicate}");
    }
}

#[rstest]
fn range_set_inside_boolean_trees(mut conn: PgConnection) {
    setup(&mut conn);
    for predicate in [
        "(dn <@ '{[-1000,1000)}'::int8multirange OR dn = 49999)",
        "NOT (dn <@ '{[-1000,1000)}'::int8multirange OR dn = 49999)",
        "(dn <@ '{[-1000,1000)}'::int8multirange AND dn > 0)",
    ] {
        assert_eq!(
            pushdown_count(&mut conn, predicate),
            postgres_count(&mut conn, predicate),
            "{predicate}"
        );
    }
}

#[rstest]
fn range_set_is_pushed_down(mut conn: PgConnection) {
    setup(&mut conn);
    let literal = tantivy_query(&mut conn, "dn <@ '{[1,5),[10,20)}'::int8multirange");
    assert!(literal.contains(r#""range_set":{"field":"dn","ranges":[[1,4],[10,19]]}"#), "{literal}");

    // An uncorrelated sub-select is solved when the scan starts.
    let subselect = tantivy_query(&mut conn, "dn <@ (SELECT '{[1,5)}'::int8multirange)");
    assert!(subselect.contains("range_set"), "{subselect}");
}

#[rstest]
fn range_set_in_row_policy(mut conn: PgConnection) {
    setup(&mut conn);
    r#"
    CREATE FUNCTION range_set_test_ranges() RETURNS int8multirange
        LANGUAGE sql STABLE AS $$ SELECT current_setting('range_set_test.ranges')::int8multirange $$;
    CREATE ROLE range_set_test_reader;
    GRANT SELECT, UPDATE ON range_set_test TO range_set_test_reader;
    ALTER TABLE range_set_test ENABLE ROW LEVEL SECURITY;
    CREATE POLICY range_set_test_policy ON range_set_test TO range_set_test_reader
        USING (dn <@ (SELECT range_set_test_ranges()));
    "#
    .execute(&mut conn);

    let multirange = "{[-50000,-40000),[-100,100),[20000,20001)}";
    let expected = postgres_count(&mut conn, &format!("dn <@ '{multirange}'::int8multirange"));

    format!("SET range_set_test.ranges = '{multirange}'").execute(&mut conn);
    "SET ROLE range_set_test_reader".execute(&mut conn);
    let (count,) = "SELECT count(*) FROM range_set_test WHERE id @@@ pdb.all()"
        .fetch_one::<(i64,)>(&mut conn);
    let plan: Vec<(String,)> =
        "EXPLAIN (COSTS OFF) SELECT count(*) FROM range_set_test WHERE id @@@ pdb.all()"
            .fetch(&mut conn);
    "RESET ROLE".execute(&mut conn);

    assert_eq!(count, expected);
    let plan = plan
        .into_iter()
        .map(|(line,)| line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("range_set"), "{plan}");
}
