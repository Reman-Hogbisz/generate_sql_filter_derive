# Using CreateFilter

- Keep public examples self-contained. Use fictional data and omit consumer names, links, paths and business logic.
- Use [the branch table](README.md#choose-a-branch) to match the Diesel version and query support. The `feat/2.0` revision `cf33ae7` fails with E0308 in both feature modes. The [working example](README.md#try-it-in-a-models-crate) uses 0.1.8 at `887be0e`. Identify it as a fallback when sharing it.
- Follow [the model example](README.md#try-it-in-a-models-crate). Derive `CreateFilter` on a named struct. Pass a quoted type name to `filter_name` and an unquoted table module to `sql_path` even without `db`. Provide `crate::util::FilterSortOrder` and import `ts_rs::TS`. The generated filter supports both Serde directions.
- For queries, provide `crate::db_connection::PgPool`, `crate::util::SqlError` and the logging macros. Match the table column names, order and types. Pair `sort_by` with `sort_order`. Use `filter_with_count_book` for a page and its page count, or `count_book` for total rows.
- Run `cargo test` for the filter types and `cargo check --features db` for the database methods in the example crate. Inspect [the request fields](README.md#build-a-request) when changing a model.
