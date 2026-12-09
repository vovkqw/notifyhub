// Package migrations embeds the SQL migration files.
package migrations

import "embed"

// FS contains the SQL migrations.
//
//go:embed *.sql
var FS embed.FS
