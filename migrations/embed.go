package migrations

import _ "embed"

// InitSQL contains the idempotent initial PostgreSQL schema and seed data.
//
//go:embed 001_init.sql
var InitSQL string
