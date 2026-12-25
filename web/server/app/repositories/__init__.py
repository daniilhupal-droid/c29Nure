"""Data access layer: SQL only, no HTTP and no business decisions.

Every function takes an open connection, so the service layer decides which statements run in
one transaction."""
