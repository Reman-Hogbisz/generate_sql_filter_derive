# Using CreateFilter

- Keep public examples self-contained. Use fictional data and omit consumer names, links, paths and business logic.
- Use [the branch table](README.md#choose-a-branch) to match the Diesel version and query support. `feat/diesel-2.0.0` 0.1.7 targets Diesel 2 with PostgreSQL. Database methods are always enabled. Use an optional branch for a build without Diesel.
- Follow [the model example](README.md#try-it-in-a-models-crate). Derive `CreateFilter` on a named struct. Pass a quoted type name to `filter_name` and an unquoted table module to `sql_path`. Provide `crate::util::FilterSortOrder` and import `ts_rs::TS` and `serde::Deserialize`. The generated filter supports deserialization only.
- For queries, provide `crate::db_connection::PgPool`, `crate::util::SqlError` and the logging macros. Match the table column names, order and types. Pair `sort_by` with `sort_order`. Use `filter_with_count_book` for a page and its page count, or `count_book` for total rows.
- Run `cargo check` for the database methods and `cargo test` for TypeScript exports in the example crate. Inspect [the request fields](README.md#build-a-request) when changing a model.
