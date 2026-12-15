# generate_sql_filter_derive

**`feat/2.0` · 0.2.0**

`#[derive(CreateFilter)]` creates a filter, a sort key enum and an `And`/`Or` enum from a named Rust struct. **Build blocked.** Revision `cf33ae7` fails with E0308 in both feature modes. Two functions in `string.rs` return `proc_macro2::TokenStream` where `proc_macro::TokenStream` is required.

For a working filter with optional Diesel 2 queries, use the **0.1.8 fallback** below. The example pins `feat/diesel-2.0.0-optional` at `887be0e`. It does not run on 0.2.0.

## Choose a branch

| Git branch | Version | Backend | Generated filter |
| --- | --- | --- | --- |
| `main` | 0.1.7 | Diesel 1.4, PostgreSQL | Deserialize, TypeScript, queries always enabled |
| `feat/diesel-1-optional` | 0.1.7 | Diesel 1.4, PostgreSQL | Deserialize, TypeScript, optional queries |
| `feat/diesel-2.0.0` | 0.1.7 | Diesel 2, PostgreSQL | Deserialize, TypeScript, queries always enabled |
| `feat/diesel-2.0.0-optional` | 0.1.8 | Diesel 2, PostgreSQL | Serialize, deserialize, TypeScript, optional queries |
| `feat/client_filter_struct` | 0.1.5 | Client only | Serialize a request without Diesel or TypeScript |
| `feat/2.0` | 0.2.0 | Diesel 2, PostgreSQL | Experimental workspace, build blocked at `cf33ae7` |

Several branches share version `0.1.7`. Choose by Diesel version and whether you need queries. The dependency below pins the exact revision for the example.

## Try it in a models crate

Add these entries to the consumer's `Cargo.toml`. This configuration enables database queries only when you select the consumer's `db` feature. For a database-only crate, the derive's defaults already enable `db`.

```toml
[dependencies]
generate_sql_filter_derive = { git = "https://github.com/Reman-Hogbisz/generate_sql_filter_derive", rev = "887be0ee226a67d5b837abfe898ac75695b96ea0", default-features = false }
serde = { version = "1", features = ["derive"] }
ts-rs = "7.1"
diesel = { version = "~2.3", features = ["postgres", "r2d2"], optional = true }
log = { version = "0.4", optional = true }

[features]
db = ["generate_sql_filter_derive/db", "dep:diesel", "dep:log"]
```

Put this example in `src/lib.rs`. In an existing project, reuse the matching schema, pool and utility types. The expansion imports `crate::util::*` in every build and adds `crate::db_connection::*` and the Diesel prelude with `db`. Bring `TS` and the logging macros into scope where you derive the filter.

```rust
pub mod util {
    #[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize, ts_rs::TS)]
    #[ts(export)]
    pub enum FilterSortOrder {
        Asc,
        Desc,
    }

    #[cfg(feature = "db")]
    #[derive(Debug)]
    pub enum SqlError {
        ConnectionError,
        DieselError(diesel::result::Error),
    }
}

#[cfg(feature = "db")]
pub mod db_connection {
    use diesel::{
        pg::PgConnection,
        r2d2::{ConnectionManager, Pool},
    };
    pub type PgPool = Pool<ConnectionManager<PgConnection>>;
}

#[cfg(feature = "db")]
pub mod schema {
    diesel::table! {
        books (id) {
            id -> Integer,
            title -> Text,
            subtitle -> Nullable<Text>,
            out_of_print -> Bool,
        }
    }
}

pub mod book {
    use generate_sql_filter_derive::CreateFilter;
    #[cfg(feature = "db")]
    use log::{debug, error};
    use ts_rs::TS;

    #[derive(CreateFilter)]
    #[cfg_attr(feature = "db", derive(diesel::Queryable))]
    #[filter_name("BookFilter")]
    #[sql_path(crate::schema::books)]
    pub struct Book {
        pub id: i32,
        pub title: String,
        pub subtitle: Option<String>,
        pub out_of_print: bool,
    }

    pub fn search() -> BookFilter {
        BookFilter {
            title_contains_insensitive: Some("orchard".into()),
            subtitle_is_none: Some(false),
            out_of_print: Some(false),
            sort_by: Some(BookSortBy::Id),
            sort_order: Some(FilterSortOrder::Desc),
            limit: Some(10),
            ..Default::default()
        }
    }

    #[cfg(feature = "db")]
    pub fn list(pool: &PgPool) -> Result<(Vec<Book>, i64), SqlError> {
        search().filter_with_count_book(pool)
    }
}
```

Run `cargo test` in the consumer to export the TypeScript bindings. Run `cargo check --features db` to check the query methods against the schema. The example needs no running database for either command. Linking a PostgreSQL executable requires libpq.

Both `#[filter_name(...)]` and `#[sql_path(...)]` are required even when `db` is off. Give `filter_name` a quoted Rust identifier and `sql_path` the unquoted table module. The derive uses Rust field names as column names. With `db`, the model must load from the table's default column selection in schema order.

## Build a request

The following JSON deserializes into the same filter as `search()` above.

```json
{
  "title_contains_insensitive": "orchard",
  "subtitle_is_none": false,
  "out_of_print": false,
  "sort_by": "Id",
  "sort_order": "Desc",
  "limit": 10
}
```

`BookFilter::default()` leaves every condition unset. The example finds up to ten books in print whose title contains “orchard” regardless of case and whose subtitle is present, highest ID first.

| Model field | Generated filter fields |
| --- | --- |
| `id: i32` | `id`, `id_not`, `id_in`, `id_not_in` and the ranges `id_gt`, `id_gte`, `id_lt`, `id_lte` |
| `out_of_print: bool` | `out_of_print`, `out_of_print_not`, `out_of_print_in`, `out_of_print_not_in` |
| `title: String` | Equality and lists, plus `title_contains`, `title_starts_with`, `title_ends_with`. Insert `not_` before the operation to negate it and append `_insensitive` to use PostgreSQL `ILIKE`. SQL wildcards `%` and `_` remain active. |
| `subtitle: Option<String>` | `subtitle_is_some` takes a string, `subtitle_is_some_in` takes a list. Their negative forms are `subtitle_is_not_some` and `subtitle_is_not_some_in`. Set `subtitle_is_none` to `true` for NULL or `false` for non-NULL. Negative comparisons include NULL by default. |

The macro inspects type spelling. For example, `DateTime<Utc>` gets ranges, `Option<String>` gets nullable comparisons only, and `Vec<String>` and `serde_json::Value` are skipped. Check the exported fields when changing a model's types.

- `and_or` defaults to `And`. `Or` applies to every condition. Keep mandatory access restrictions separate from client-controlled alternatives.
- Set both `sort_by` and `sort_order` to enable sorting. A field such as `out_of_print` becomes `OutOfPrint`. Without both settings the query has no explicit order.
- `page` starts at zero and `limit` defaults to 100. Negative values revert to those defaults. A zero limit returns no rows and reports one page.

| Method on `BookFilter` | Successful result |
| --- | --- |
| `filter_book(pool)` | One page of rows as `Vec<Book>` |
| `filter_with_count_book(pool)` | `(Vec<Book>, i64)`. The second value is the **number of pages**, computed from a separate count query. |
| `count_book(pool)` | Total matching rows as `i64`, independent of pagination |

Method suffixes use the lowercase model name without adding underscores.
For example, `BookReview` generates `filter_bookreview`. All database methods
are synchronous. In an async handler, run them on a blocking thread pool.
