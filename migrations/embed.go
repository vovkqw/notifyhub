// Package migrations встраивает файлы SQL-миграций.
package migrations

import "embed"

// FS содержит SQL-миграции.
//
//go:embed *.sql
var FS embed.FS
