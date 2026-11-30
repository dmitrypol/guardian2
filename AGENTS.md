Work directly in the current checkout, do not create git commits or branches
Use appropriate pub vs pub(crate) vs pub(super) visibility modifier on all Rust functions / structs
Put common business logic into separate files and references them in main.rs
Use appropriate imports at the top of each Rust file and shorter names in the code
Use CodeGraph first for code exploration if the repository has a .codegraph directory.
Read the current implementation before editing.
Add type for various custom data structures such as ports and arguments to make it more clear
Focus on keeping the code easy to read.  
Keep lines to 100 chars at most, functions to 40 lines and files to 300 lines.  
These are guidelines, it's OK to exceed by a little when it will make code harder to follow.  
Created helpers around meaningful operations, rather than only to satisfy length limits.
Keep each line focused on one clear step. 
Avoid nested if and match statements, keep code flat and do early returns
Use appropriately named intermediate variables instead of combining function calls in one line
Run tests and cargo fmt after every change
Suggest ways to DRY up code after every change

Within each Rust source file, after file-level documentation and imports, use this order:
Constants.
Traits.
Structs, with each struct's corresponding `impl` blocks immediately below it.
Enums with each enum's `impl` block immediately below it.
If one struct or enum uses another the child should be before parent in .rs file.  
Public functions.
Private functions.
Helper functions should be below functions that call them.
Do not create unit, only integration tests in tests folder