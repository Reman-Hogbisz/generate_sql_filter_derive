# generate_sql_filter_derive

**`feat/client_filter_struct` · 0.1.5**

`#[derive(CreateFilter)]` builds a serializable filter and sort key enum from a named struct. Use it to send a search request from Rust without linking Diesel.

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

## Try it in a client crate

Add these dependencies to your `Cargo.toml`.

```toml
[dependencies]
generate_sql_filter_derive = { git = "https://github.com/Reman-Hogbisz/generate_sql_filter_derive", rev = "d3a68234d34553d797c132918fdf211df4445d28" }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

Put the following in `src/lib.rs`. Derive `CreateFilter` on a struct with named fields and pass a quoted Rust identifier to `filter_name`. The macro imports `crate::util::*`. Define `FilterSortOrder` there and import `serde::Serialize` in the model module.

```rust
pub mod util {
    #[derive(Clone, Copy, Debug, PartialEq, serde::Serialize)]
    pub enum FilterSortOrder {
        Asc,
        Desc,
    }
}

pub mod book {
    use generate_sql_filter_derive::CreateFilter;
    use serde::Serialize;

    #[derive(CreateFilter)]
    #[filter_name("BookFilter")]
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
}

#[test]
fn serialize_search() {
    let request = serde_json::to_value(book::search()).unwrap();
    assert_eq!(request["title_contains_insensitive"], "orchard");
    assert_eq!(request["sort_by"], "Id");
    assert_eq!(request["limit"], 10);
    assert!(request["page"].is_null());
}
```

Run `cargo test` to check the serialized request. To produce an HTTP request body, call `serde_json::to_string(&book::search())` and handle the returned `Result`.

## Build a request

`BookFilter::default()` leaves every option unset. The generated serializer includes unset fields as JSON `null`. Set `sort_by` and `sort_order` together. A field such as `out_of_print` becomes `BookSortBy::OutOfPrint`.

| Model field | Request fields |
| --- | --- |
| `id: i32` | `id`, `id_not`, `id_in`, `id_not_in`, `id_gt`, `id_gte`, `id_lt`, `id_lte` |
| `out_of_print: bool` | `out_of_print`, `out_of_print_not`, `out_of_print_in`, `out_of_print_not_in` |
| `title: String` | Equality and lists, plus `title_contains`, `title_starts_with` and `title_ends_with`. Insert `not_` before the operation or append `_insensitive` for variants such as `title_not_contains_insensitive`. |
| `subtitle: Option<String>` | `subtitle_is_some`, `subtitle_is_some_in`, `subtitle_is_not_some`, `subtitle_is_not_some_in`, `subtitle_is_none` |

The receiving service interprets `limit`, `page` and the predicates. This version generates `BookFilter` and `BookSortBy` with `Serialize` only. It has no `sql_path` attribute, `and_or` field, `db` feature, TypeScript exports or database methods.
