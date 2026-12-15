# Using CreateFilter

- Keep public examples self-contained. Use fictional data and omit consumer names, links, paths and business logic.
- Use [the client example](README.md#try-it-in-a-client-crate) for `feat/client_filter_struct` 0.1.5. Add `#[filter_name("BookFilter")]` to a named struct with `CreateFilter`. The only helper attribute is `filter_name`.
- Provide `crate::util::FilterSortOrder` and import `serde::Serialize` beside the model. Build `BookFilter` with `..Default::default()` and pair `BookSortBy` with a sort direction.
- Run `cargo test` in the example crate. Verify that unset request fields serialize as null and that the receiver accepts the selected predicates.
- For deserialization, TypeScript, `and_or` or database methods, [select a different branch](README.md#choose-a-branch).
