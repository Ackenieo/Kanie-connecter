package migrations

import "embed"

// FS embeds the ordered PostgreSQL migration scripts for cmd/meshd startup.
//
//go:embed *.sql
var FS embed.FS
