package tstproxy

import (
	"context"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // Driver para database/sql
)

// TestSelect1AsUm testa conexão ao pgrollback usando database/sql e executa SELECT 1 as um.
func TestSelect1AsUm(t *testing.T) {
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		return
	}

	db, ctx, cleanup := connectToProxyForTest(t, "select_test")
	defer cleanup()

	db.SetConnMaxLifetime(30 * time.Second)
	db.SetMaxOpenConns(1)

	queryTimeout := getOrDefault(cfg.Test.QueryTimeout.Duration, 5*time.Second)
	queryCtx, queryCancel := context.WithTimeout(ctx, queryTimeout)
	defer queryCancel()

	var result int
	err := db.QueryRowContext(queryCtx, "SELECT 1 as um").Scan(&result)
	if err != nil {
		t.Fatalf("Failed to execute SELECT 1 as um: %v", err)
	}

	if result != 1 {
		t.Errorf("Expected result to be 1, got %d", result)
	}

	t.Logf("Successfully executed SELECT 1 as um and got result: %d", result)
	t.Logf("This confirms the pgrollback server correctly handles SELECT queries with column aliases")
}

// TestSelectRowsWithMixedColumnTypes runs a 10-row SELECT through the proxy,
// discovers how many fields are returned, and asserts at least two different column types.
func TestSelectRowsWithMixedColumnTypes(t *testing.T) {
	cfg := getConfigForProxyTest(t)

	db, ctx, cleanup := connectToProxyForTest(t, "select_mixed_types")
	defer cleanup()

	queryTimeout := getOrDefault(cfg.Test.QueryTimeout.Duration, 5*time.Second)
	queryCtx, queryCancel := context.WithTimeout(ctx, queryTimeout)
	defer queryCancel()

	rows, err := db.QueryContext(queryCtx, `SELECT g AS id, 'user_' || g AS name, now() AS created_at, g % 2 = 0 AS active
		FROM generate_series(1, 20) AS g LIMIT 10`)
	if err != nil {
		t.Fatalf("Failed to execute SELECT: %v", err)
	}
	defer rows.Close()

	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		t.Fatalf("Failed to get column types: %v", err)
	}
	fieldCount := len(columnTypes)
	t.Logf("Query returns %d fields (columns)", fieldCount)

	typeNames := make(map[string]struct{})
	for _, ct := range columnTypes {
		typeNames[ct.DatabaseTypeName()] = struct{}{}
	}
	uniqueTypeCount := len(typeNames)
	if uniqueTypeCount < 2 {
		t.Errorf("expected at least 2 different column types, got %d: %v", uniqueTypeCount, typeNames)
	}
	t.Logf("Column types present: %v", typeNames)

	rowCount := 0
	for rows.Next() {
		rowCount++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("Error iterating rows: %v", err)
	}

	if rowCount != 10 {
		t.Errorf("expected row count 10, got %d", rowCount)
	}
	t.Logf("Row count: %d", rowCount)
}
