// Copyright (c) 2020 Mercari, Inc.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of
// this software and associated documentation files (the "Software"), to deal in
// the Software without restriction, including without limitation the rights to
// use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
// the Software, and to permit persons to whom the Software is furnished to do so,
// subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
// FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
// COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
// IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
// CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

package spanner

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"

	"github.com/roryq/wrench/pkg/spanner/testdata/with_proto/proto/types"
	"github.com/roryq/wrench/pkg/spannerz"
)

const (
	singerTable    = "Singers"
	migrationTable = "SchemaMigrations"
)

type (
	column struct {
		ColumnName  string `spanner:"column_name"`
		SpannerType string `spanner:"spanner_type"`
		IsNullable  string `spanner:"is_nullable"`
	}

	singer struct {
		SingerID  string
		FirstName string
	}

	migration struct {
		Version int64
		Dirty   bool
	}

	model struct {
		ModelName string `spanner:"model_name"`
	}

	tableWithStatus struct {
		ID          string             `spanner:"ID"`
		Status      types.Status       `spanner:"Status"`
		NestedField *types.ComplexType `spanner:"NestedField"`
	}
)

const (
	envSpannerProjectID  = "SPANNER_PROJECT_ID"
	envSpannerInstanceID = "SPANNER_INSTANCE_ID"
	envSpannerDatabaseID = "SPANNER_DATABASE_ID"
)

func TestLoadDDL(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	gotDDL, err := client.LoadDDL(ctx)
	if err != nil {
		t.Fatalf("failed to load ddl: %v", err)
	}

	wantDDL, err := os.ReadFile("testdata/schema.sql")
	if err != nil {
		t.Fatalf("failed to read ddl file: %v", err)
	}

	if want, got := string(wantDDL), string(gotDDL); want != got {
		t.Errorf("want: \n%s\n but got: \n%s", want, got)
	}
}

func TestExecuteRepeatableMigrations(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	repeatableTableName := "RepeatableHistory"
	err := client.EnsureRepeatableMigrationTable(ctx, repeatableTableName)
	require.NoError(t, err)

	migrations := Migrations{
		{
			Name:         "create_view",
			FileName:     "R__create_view.sql",
			IsRepeatable: true,
			Statements:   []string{"CREATE VIEW SingerNames SQL SECURITY INVOKER AS SELECT 1 AS Col1"},
			Checksum:     "hash1",
			Kind:         StatementKindDDL,
		},
	}

	// 1. Initial execution
	output, err := client.ExecuteRepeatableMigrations(ctx, migrations, repeatableTableName, 1, nil)
	require.NoError(t, err)
	assert.Len(t, output, 1)
	assert.Contains(t, output, "R__create_view.sql")

	// 2. Second execution with same checksum should be skipped
	output, err = client.ExecuteRepeatableMigrations(ctx, migrations, repeatableTableName, 1, nil)
	require.NoError(t, err)
	assert.Empty(t, output)

	// 3. Execution with different checksum should run again
	migrations[0].Checksum = "hash2"
	migrations[0].Statements = []string{"CREATE OR REPLACE VIEW SingerNames SQL SECURITY INVOKER AS SELECT 2 AS Col1"}
	output, err = client.ExecuteRepeatableMigrations(ctx, migrations, repeatableTableName, 1, nil)
	require.NoError(t, err)
	assert.Len(t, output, 1)

	// 4. Verify that it errors if a non-repeatable migration is passed
	nonRepeatable := Migrations{
		{
			Version:      1,
			FileName:     "001.sql",
			IsRepeatable: false,
		},
	}
	_, err = client.ExecuteRepeatableMigrations(ctx, nonRepeatable, repeatableTableName, 1, nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "is not a repeatable migration")
}

func TestExecuteRepeatableMigrations_EndToEnd(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	repeatableTableName := "RepeatableHistoryEndToEnd"
	err := client.EnsureRepeatableMigrationTable(ctx, repeatableTableName)
	require.NoError(t, err)

	dir := t.TempDir()

	// 1. Initial run
	migrationFile := filepath.Join(dir, "R__view.sql")
	content1 := "CREATE VIEW MyView SQL SECURITY INVOKER AS SELECT 1 AS Col1"
	require.NoError(t, os.WriteFile(migrationFile, []byte(content1), 0o644))

	ms, err := LoadMigrations(dir, nil, false, PlaceholderOptions{})
	require.NoError(t, err)
	require.Len(t, ms, 1)

	output, err := client.ExecuteRepeatableMigrations(ctx, ms, repeatableTableName, 1, nil)
	require.NoError(t, err)
	assert.Len(t, output, 1)

	// 2. Second run (no change)
	ms, err = LoadMigrations(dir, nil, false, PlaceholderOptions{})
	require.NoError(t, err)
	output, err = client.ExecuteRepeatableMigrations(ctx, ms, repeatableTableName, 1, nil)
	require.NoError(t, err)
	assert.Empty(t, output)

	// 3. Third run (content changed)
	content2 := "CREATE OR REPLACE VIEW MyView SQL SECURITY INVOKER AS SELECT 2 AS Col1"
	require.NoError(t, os.WriteFile(migrationFile, []byte(content2), 0o644))

	ms, err = LoadMigrations(dir, nil, false, PlaceholderOptions{})
	require.NoError(t, err)
	output, err = client.ExecuteRepeatableMigrations(ctx, ms, repeatableTableName, 1, nil)
	require.NoError(t, err)
	assert.Len(t, output, 1)
}

func TestApplyDDLFile(t *testing.T) {
	ctx := context.Background()

	ddl, err := os.ReadFile("testdata/ddl.sql")
	if err != nil {
		t.Fatalf("failed to read ddl file: %v", err)
	}

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	if err := client.ApplyDDLFile(ctx, ddl, PlaceholderOptions{}, nil); err != nil {
		t.Fatalf("failed to apply ddl file: %v", err)
	}

	ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT column_name, spanner_type FROM information_schema.columns WHERE table_catalog = '' AND table_name = @table AND column_name = @column",
		Params: map[string]interface{}{
			"table":  singerTable,
			"column": "Foo",
		},
	})
	defer ri.Stop()

	row, err := ri.Next()
	if err == iterator.Done {
		t.Fatalf("failed to get table information: %v", err)
	}

	c := &column{}
	if err := row.ToStruct(c); err != nil {
		t.Fatalf("failed to convert row to struct: %v", err)
	}

	if want, got := "Foo", c.ColumnName; want != got {
		t.Errorf("want %s, but got %s", want, got)
	}

	if want, got := "STRING(MAX)", c.SpannerType; want != got {
		t.Errorf("want %s, but got %s", want, got)
	}
}

func TestApplyDDLFileWithPlaceholders(t *testing.T) {
	ctx := context.Background()

	ddl, err := os.ReadFile("testdata/placeholders/0001.sql")
	if err != nil {
		t.Fatalf("failed to read ddl file: %v", err)
	}

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	placeholderOptions := PlaceholderOptions{
		Placeholders:       TestPlaceholders,
		ReplacementEnabled: true,
	}
	if err := client.ApplyDDLFile(ctx, ddl, placeholderOptions, nil); err != nil {
		t.Fatalf("failed to apply ddl file: %v", err)
	}

	ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT model_name FROM information_schema.models WHERE model_catalog='' AND model_name= @model",
		Params: map[string]interface{}{
			"model": "custom_ai_model2",
		},
	})
	defer ri.Stop()

	row, err := ri.Next()
	if err == iterator.Done {
		t.Fatalf("failed to get table information: %v", err)
	}

	c := &model{}
	if err := row.ToStruct(c); err != nil {
		t.Fatalf("failed to convert row to struct: %v", err)
	}

	if want, got := "custom_ai_model2", c.ModelName; want != got {
		t.Errorf("want %s, but got %s", want, got)
	}
}

func TestApplyDMLFile(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	tests := []struct {
		name                   string
		dmlFile                string
		partitioned            bool
		placeholderOptions     PlaceholderOptions
		partitionedConcurrency int
		wantRowValue           singer
	}{
		{
			name:         "normal DML",
			dmlFile:      "testdata/dml.sql",
			partitioned:  false,
			wantRowValue: singer{SingerID: "1", FirstName: "Bar"},
		},
		{
			name:        "normal DML with placeholders",
			dmlFile:     "testdata/dml_with_placeholders.sql",
			partitioned: false,
			placeholderOptions: PlaceholderOptions{
				Placeholders:       TestPlaceholders,
				ReplacementEnabled: true,
			},
			wantRowValue: singer{SingerID: "1", FirstName: "projectID134-instanceID456-databaseID789"},
		},
		{
			name:                   "partitioned DML",
			dmlFile:                "testdata/dml.sql",
			partitioned:            true,
			partitionedConcurrency: 1,
			wantRowValue:           singer{SingerID: "1", FirstName: "Bar"},
		},
		{
			name:                   "partitioned DML concurrently",
			dmlFile:                "testdata/dml.sql",
			partitioned:            true,
			partitionedConcurrency: 10,
			wantRowValue:           singer{SingerID: "1", FirstName: "Bar"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			key := "1"

			_, err := client.spannerClient.Apply(
				ctx,
				[]*spanner.Mutation{
					spanner.InsertOrUpdate(singerTable, []string{"SingerID", "FirstName"}, []interface{}{key, "Foo"}),
				},
			)
			if err != nil {
				t.Fatalf("failed to apply mutation: %v", err)
			}

			dml, err := os.ReadFile(tc.dmlFile)
			if err != nil {
				t.Fatalf("failed to read dml file: %v", err)
			}

			n, err := client.ApplyDMLFile(ctx, dml, tc.partitioned, tc.partitionedConcurrency, tc.placeholderOptions)
			if err != nil {
				t.Fatalf("failed to apply dml file: %v", err)
			}

			if want, got := int64(1), n; want != got {
				t.Fatalf("want %d, but got %d", want, got)
			}

			row, err := client.spannerClient.Single().ReadRow(ctx, singerTable, spanner.Key{key}, []string{"SingerID", "FirstName"})
			if err != nil {
				t.Fatalf("failed to read row: %v", err)
			}

			gotRowValue := &singer{}
			if err := row.ToStruct(gotRowValue); err != nil {
				t.Fatalf("failed to convert row to struct: %v", err)
			}

			assert.Equal(t, &tc.wantRowValue, gotRowValue, "want %v, but got %v", tc.wantRowValue, gotRowValue)
		})
	}
}

func TestExecuteMigrations(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	// to ensure partitioned-dml (000003.sql) will be applied correctly, insert a row before migration.
	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(singerTable, []string{"SingerID", "FirstName"}, []interface{}{"1", "foo"}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	migrations, err := LoadMigrations("testdata/migrations", nil, false, PlaceholderOptions{})
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}

	var migrationsOutput MigrationsOutput
	// only apply 000002.sql by specifying limit 1.
	if migrationsOutput, err = client.ExecuteMigrations(ctx, migrations, 1, migrationTable, 1, nil, false); err != nil {
		t.Fatalf("failed to execute migration: %v", err)
	}

	if len(migrationsOutput) != 0 {
		t.Errorf("want zero length migrationInfo, but got %v", len(migrationsOutput))
	}

	// ensure that only 000002.sql has been applied.
	ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "YES")
	ensureMigrationVersionRecord(t, ctx, client, 2, false)
	ensureMigrationHistoryRecord(t, ctx, client, 2, false)

	// execute remaining migrations
	if migrationsOutput, err = client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, 1, nil, false); err != nil {
		t.Fatalf("failed to execute migration: %v", err)
	}

	if want, got := int64(1), migrationsOutput["000003.sql"].RowsAffected; want != got {
		t.Errorf("migration %q: want %d rows affected, but got %d", "000003.sql", want, got)
	}

	// ensure that 000003.sql, 000004.sql, and 000005.sql have been applied.
	ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "NO")
	ensureMigrationVersionRecord(t, ctx, client, 5, false)
	ensureMigrationHistoryRecord(t, ctx, client, 5, false)

	// ensure that schema is not changed and ExecuteMigrate is safely finished even though no migrations should be applied.
	ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "NO")
	ensureMigrationVersionRecord(t, ctx, client, 5, false)

	// ensure that 000005.sql has been applied, inserting an additional 4 rows
	if want, got := int64(4), migrationsOutput["000005.sql"].RowsAffected; want != got {
		t.Errorf("migration %q: want %d rows affected, but got %d", "000005.sql", want, got)
	}
}

func TestExecuteMigrationsWithPlaceholders(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	// Skip the first migration as it involves an LLM model registration statement that is not supported by the emulator.
	migrations, err := LoadMigrations("testdata/placeholders", nil, false, PlaceholderOptions{
		Placeholders:       TestPlaceholders,
		ReplacementEnabled: true,
	})
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}

	var migrationsOutput MigrationsOutput
	if migrationsOutput, err = client.ExecuteMigrations(ctx, migrations, 1, migrationTable, 1, nil, false); err != nil {
		t.Fatalf("failed to execute migration: %v", err)
	}

	if len(migrationsOutput) != 0 {
		t.Errorf("want zero length migrationInfo, but got %v", len(migrationsOutput))
	}

	// ensure that only 0002.sql has been applied.
	ensureMigrationVersionRecord(t, ctx, client, 1, false)
}

func ensureMigrationColumn(t *testing.T, ctx context.Context, client *Client, columnName, spannerType, isNullable string) {
	t.Helper()

	ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT column_name, spanner_type, is_nullable FROM information_schema.columns WHERE table_catalog = '' AND table_name = @table AND column_name = @column",
		Params: map[string]interface{}{
			"table":  singerTable,
			"column": columnName,
		},
	})
	defer ri.Stop()

	row, err := ri.Next()
	if err == iterator.Done {
		t.Fatalf("failed to get table information: %v", err)
	}

	c := &column{}
	if err := row.ToStruct(c); err != nil {
		t.Fatalf("failed to convert row to struct: %v", err)
	}

	if want, got := spannerType, c.SpannerType; want != got {
		t.Errorf("want %s, but got %s", want, got)
	}

	if want, got := isNullable, c.IsNullable; want != got {
		t.Errorf("want %s, but got %s", want, got)
	}
}

func TestGetRepeatableMigrationHistory(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	repeatableTableName := "RepeatableHistory"
	err := client.EnsureRepeatableMigrationTable(ctx, repeatableTableName)
	require.NoError(t, err)

	checksum := "abc123def"
	name := "my_view"
	_, err = client.spannerClient.Apply(ctx, []*spanner.Mutation{
		spanner.InsertOrUpdate(repeatableTableName, []string{"Name", "Checksum", "AppliedAt"}, []interface{}{name, checksum, spanner.CommitTimestamp}),
	})
	require.NoError(t, err)

	history, err := client.GetRepeatableMigrationHistory(ctx, repeatableTableName)
	require.NoError(t, err)
	require.Len(t, history, 1)
	assert.Equal(t, name, history[0].Name)
	assert.Equal(t, checksum, history[0].Checksum)
	assert.False(t, history[0].AppliedAt.IsZero())
}

func ensureMigrationHistoryRecord(t *testing.T, ctx context.Context, client *Client, version int64, dirty bool) {
	history, err := client.GetMigrationHistory(ctx, migrationTable)
	for i := range history {
		if history[i].Version == version && history[i].Dirty == dirty {
			return
		}
	}
	if err != nil {
		t.Fatalf("failed to get history: %v", err)
	}

	t.Errorf("(version %d, dirty %v) not found in history", version, dirty)
}

func ensureMigrationVersionRecord(t *testing.T, ctx context.Context, client *Client, version int64, dirty bool) {
	t.Helper()

	row, err := client.spannerClient.Single().ReadRow(ctx, migrationTable, spanner.Key{version}, []string{"Version", "Dirty"})
	if err != nil {
		t.Fatalf("failed to read row: %v", err)
	}

	m := &migration{}
	if err := row.ToStruct(m); err != nil {
		t.Fatalf("failed to convert row to struct: %v", err)
	}

	if want, got := version, m.Version; want != got {
		t.Errorf("want %d, but got %d", want, got)
	}

	if want, got := dirty, m.Dirty; want != got {
		t.Errorf("want %t, but got %t", want, got)
	}
}

func TestGetSchemaMigrationVersion(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	version := 1
	dirty := false

	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(migrationTable, []string{"Version", "Dirty"}, []interface{}{version, dirty}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	v, d, err := client.GetSchemaMigrationVersion(ctx, migrationTable)
	if err != nil {
		t.Fatalf("failed to get version: %v", err)
	}

	if want, got := uint(version), v; want != got {
		t.Errorf("want %d, but got %d", want, got)
	}

	if want, got := dirty, d; want != got {
		t.Errorf("want %t, but got %t", want, got)
	}
}

func TestSetSchemaMigrationVersion(t *testing.T) {
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	version := 1
	dirty := false

	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(migrationTable, []string{"Version", "Dirty"}, []interface{}{version, dirty}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	nextVersion := 2
	nextDirty := true

	if err := client.setSchemaMigrationVersion(ctx, uint(nextVersion), nextDirty, migrationTable); err != nil {
		t.Fatalf("failed to set version: %v", err)
	}

	ensureMigrationVersionRecord(t, ctx, client, int64(nextVersion), nextDirty)
}

func TestEnsureMigrationTable(t *testing.T) {
	ctx := context.Background()

	tests := map[string]struct {
		table string
	}{
		"table already exists": {table: migrationTable},
		"table does not exist": {table: "SchemaMigrations2"},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			client, done := testClientWithDatabase(t, ctx)
			defer done()

			if err := client.EnsureMigrationTable(ctx, test.table); err != nil {
				t.Fatalf("failed to ensure migration table: %v", err)
			}

			ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
				SQL: "SELECT table_name FROM information_schema.tables WHERE table_catalog = '' AND table_name = @table",
				Params: map[string]interface{}{
					"table": test.table,
				},
			})
			defer ri.Stop()

			row, err := ri.Next()
			if err == iterator.Done {
				t.Fatalf("failed to get table information: %v", err)
			}

			ta := &table{}
			if err := row.ToStruct(ta); err != nil {
				t.Fatalf("failed to convert row to struct: %v", err)
			}

			if want, got := test.table, ta.TableName; want != got {
				t.Errorf("want %s, but got %s", want, got)
			}
		})
	}

	t.Run("also creates history table", func(t *testing.T) {
		client, done := testClientWithDatabase(t, ctx)
		defer done()

		if err := client.EnsureMigrationTable(ctx, migrationTable); err != nil {
			t.Fatalf("failed to ensure migration table: %v", err)
		}

		exists, err := client.tableExists(ctx, migrationTable+historyStr)
		if err != nil {
			t.Fatalf("failed to check history table existence: %v", err)
		}
		if !exists {
			t.Fatal("failed to create history table")
		}
	})
}

func TestClient_DetermineUpgradeStatus(t *testing.T) {
	type args struct {
		tableName    string
		ddlStatement string
	}
	tests := []struct {
		name    string
		args    args
		want    UpgradeStatus
		wantErr bool
	}{
		{
			string(FirstRun),
			args{"NonExistentTable", ""},
			FirstRun,
			false,
		},
		{
			string(ExistingMigrationsNoUpgrade),
			args{migrationTable, "DROP TABLE " + migrationTable + historyStr},
			ExistingMigrationsNoUpgrade,
			false,
		},
		{
			string(ExistingMigrationsUpgradeStarted),
			args{migrationTable, createUpgradeIndicatorSql},
			ExistingMigrationsUpgradeStarted,
			false,
		},
		{
			string(ExistingMigrationsUpgradeCompleted),
			args{migrationTable, ""},
			ExistingMigrationsUpgradeCompleted,
			false,
		},
		{
			"UndeterminedState",
			args{"NonExistentTable", createUpgradeIndicatorSql},
			"",
			true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			client, done := testClientWithDatabase(t, ctx)
			defer done()

			if tt.args.ddlStatement != "" {
				err := client.ApplyDDL(ctx, []string{tt.args.ddlStatement}, nil)
				if err != nil {
					t.Error(err)
				}
			}

			got, err := client.DetermineUpgradeStatus(ctx, tt.args.tableName)

			if (err != nil) != tt.wantErr {
				t.Errorf("DetermineUpgradeStatus() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("DetermineUpgradeStatus() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMigrationWithProto(t *testing.T) {
	ctx := context.Background()
	client, done := testClientWithDatabase(t, ctx)
	defer done()

	migrations, err := LoadMigrations("testdata/with_proto/migrations", nil, false, PlaceholderOptions{})
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}
	protoDescriptors, err := os.ReadFile("testdata/with_proto/proto/types_descriptor.pb")
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}
	if _, err = client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, 1, protoDescriptors, false); err != nil {
		t.Fatalf("failed to execute migration: %v", err)
	}
	history, err := client.GetMigrationHistory(ctx, migrationTable)
	if err != nil {
		t.Fatalf("failed to get migration history: %v", err)
	}
	if len(history) != 1 {
		t.Errorf("incorrect history versions: %+v", history)
	}
	ensureMigrationHistoryRecord(t, ctx, client, 1, false)

	// Insert and read back to ensure correct behaviour with proto
	testData := &tableWithStatus{
		ID:     uuid.NewString(),
		Status: types.Status_STATUS_ACTIVE,
		NestedField: &types.ComplexType{
			Field: &types.NestedComplexType{
				Value:  "test",
				Status: types.Status_STATUS_SKIPPED,
			},
		},
	}
	mutation, err := spanner.InsertStruct("TableWithStatus", testData)
	if err != nil {
		t.Fatalf("failed to create insert mutation: %v", err)
	}
	_, err = client.spannerClient.Apply(ctx, []*spanner.Mutation{mutation})
	if err != nil {
		t.Fatalf("failed to insert row with proto using struct: %v", err)
	}
	row, err := client.spannerClient.Single().ReadRow(ctx, "TableWithStatus", spanner.Key{testData.ID}, []string{"ID", "Status", "NestedField"})
	if err != nil {
		t.Fatalf("failed to read row: %v", err)
	}

	readData := &tableWithStatus{}
	if err := row.ToStruct(readData); err != nil {
		t.Fatalf("failed to scan row to struct: %v", err)
	}
	if want, got := testData.ID, readData.ID; want != got {
		t.Errorf("want ID %s, but got %s", want, got)
	}
	if want, got := testData.Status, readData.Status; want != got {
		t.Errorf("want Status %v, but got %v", want, got)
	}
	if want, got := "STATUS_ACTIVE", readData.Status.String(); want != got {
		t.Errorf("want Status string %s, but got %s", want, got)
	}
	if want, got := testData.NestedField.Field.Value, readData.NestedField.Field.Value; want != got {
		t.Errorf("want nested value %v, but got %v", want, got)
	}
	if want, got := testData.NestedField.Field.Status, readData.NestedField.Field.Status; want != got {
		t.Errorf("want nested status %v, but got %v", want, got)
	}
	if want, got := "STATUS_SKIPPED", readData.NestedField.Field.Status.String(); want != got {
		t.Errorf("want nested status string %v, but got %v", want, got)
	}
}

func TestHotfixMigration(t *testing.T) {
	ctx := context.Background()
	client, done := testClientWithDatabase(t, ctx)
	defer done()

	// apply changes from "trunk": [100, 200]
	migrations, err := LoadMigrations("testdata/hotfix/a", nil, false, PlaceholderOptions{})
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}
	if _, err = client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, 1, nil, false); err != nil {
		t.Fatalf("failed to execute migration: %v", err)
	}
	history, err := client.GetMigrationHistory(ctx, migrationTable)
	if err != nil {
		t.Fatalf("failed to get migration history: %v", err)
	}
	if len(history) != 2 {
		t.Errorf("incorrect history versions: %+v", history)
	}
	ensureMigrationHistoryRecord(t, ctx, client, 100, false)
	ensureMigrationHistoryRecord(t, ctx, client, 200, false)

	// apply changes from "hotfix" branch: [101]
	migrations, err = LoadMigrations("testdata/hotfix/b", nil, false, PlaceholderOptions{})
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}
	if _, err := client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, 1, nil, false); err != nil {
		t.Fatalf("failed to execute migration: %v", err)
	}
	history, err = client.GetMigrationHistory(ctx, migrationTable)
	if err != nil {
		t.Fatalf("failed to get migration history: %v", err)
	}
	if len(history) != 3 {
		t.Errorf("incorrect history versions: %+v", history)
	}
	ensureMigrationHistoryRecord(t, ctx, client, 101, false)
}

func TestUpgrade(t *testing.T) {
	t.Run("PriorMigrationsBackfilledInHistoryTable", func(t *testing.T) {
		ctx := context.Background()
		client, done := testClientWithDatabase(t, ctx)
		defer done()

		// run migrations
		migrations, err := LoadMigrations("testdata/migrations", nil, false, PlaceholderOptions{})
		if err != nil {
			t.Fatalf("failed to load migrations: %v", err)
		}
		if _, err := client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, 1, nil, false); err != nil {
			t.Fatalf("failed to execute migration: %v", err)
		}
		expected, err := client.GetMigrationHistory(ctx, migrationTable)
		if err != nil {
			t.Fatalf("failed to get migration history: %v", err)
		}

		// clear history table
		if err := client.ApplyDDL(ctx, []string{"DROP TABLE " + migrationTable + historyStr}, nil); err != nil {
			t.Fatalf("failed to drop migration history: %v", err)
		}
		if err := client.EnsureMigrationTable(ctx, migrationTable); err != nil {
			t.Fatalf("failed to recreate migration table: %v", err)
		}
		exists, err := client.tableExists(ctx, upgradeIndicator)
		if err != nil {
			t.Fatalf("failed to check upgrade indicator existence: %v", err)
		}
		if !exists {
			t.Error("upgrade indicator should exist")
		}
		if _, err := client.UpgradeExecuteMigrations(ctx, migrations, len(migrations), migrationTable, nil, false); err != nil {
			t.Fatalf("failed to execute migration: %v", err)
		}

		// history is backfilled
		actual, err := client.GetMigrationHistory(ctx, migrationTable)
		if err != nil {
			t.Fatalf("failed to get migration history: %v", err)
		}
		if len(expected) != len(actual) {
			t.Error("missing versions in backfilled history")
		}
		exists, err = client.tableExists(ctx, upgradeIndicator)
		if err != nil {
			t.Fatalf("failed to check upgrade indicator existence: %v", err)
		}
		if exists {
			t.Error("upgrade indicator should be dropped")
		}

		contains := func(m []MigrationHistoryRecord, v int64) bool {
			for i := range m {
				if m[i].Version == v {
					return true
				}
			}
			return false
		}

		if (contains(actual, 2) && contains(actual, 3) && contains(actual, 4)) == false {
			t.Errorf("missing version in history table %+v", actual)
		}
	})
}

func testClientWithDatabase(t *testing.T, ctx context.Context) (*Client, func()) {
	t.Helper()

	project := os.Getenv(envSpannerProjectID)
	if project == "" {
		t.Fatalf("must set %s", envSpannerProjectID)
	}

	instance := os.Getenv(envSpannerInstanceID)
	if instance == "" {
		t.Fatalf("must set %s", envSpannerInstanceID)
	}

	// TODO: take random database name and run tests parallelly.
	database := os.Getenv(envSpannerDatabaseID)
	if database == "" {
		id := uuid.New()
		database = fmt.Sprintf("wrench-test-%s", id.String()[:8])
		t.Log("creating " + database)
	}

	config := &Config{
		Project:  project,
		Instance: instance,
		Database: database,
	}

	client, err := NewClient(ctx, config)
	if err != nil {
		t.Fatalf("failed to create spanner client: %v", err)
	}

	ddl, err := os.ReadFile("testdata/schema.sql")
	if err != nil {
		t.Fatalf("failed to read schema file: %v", err)
	}

	if err := client.CreateDatabase(ctx, ddl, nil); err != nil {
		t.Fatalf("failed to create database: %v", err)
	}

	// emulator weirdness in CI
	time.Sleep(100 * time.Millisecond)

	return client, func() {
		defer client.Close()

		if err := client.DropDatabase(ctx); err != nil {
			t.Fatalf("failed to delete database: %v", err)
		}
		t.Log("dropped database " + database)
	}
}

func Test_parseDDL(t *testing.T) {
	type args struct {
		statement string
	}
	tests := []struct {
		name    string
		args    args
		wantDdl SchemaDDL
		wantErr bool
	}{
		{
			name: "CREATE TABLE",
			args: args{"CREATE TABLE Example(ID string) PRIMARY KEY(ID)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE TABLE Example(ID string) PRIMARY KEY(ID)",
				Filename:   "example.sql",
				ObjectType: "table",
			},
		},
		{
			name: "CREATE INDEX",
			args: args{"CREATE INDEX IX_Example ON Example(ID)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE INDEX IX_Example ON Example(ID)",
				Filename:   "ix_example.sql",
				ObjectType: "index",
			},
		},
		{
			name: "CREATE NULL_FILTERED INDEX",
			args: args{"CREATE NULL_FILTERED INDEX NFX_Example ON Example(ID)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE NULL_FILTERED INDEX NFX_Example ON Example(ID)",
				Filename:   "nfx_example.sql",
				ObjectType: "index",
			},
		},
		{
			name: "CREATE UNIQUE INDEX",
			args: args{"CREATE UNIQUE INDEX UX_Example ON Example(ID)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE UNIQUE INDEX UX_Example ON Example(ID)",
				Filename:   "ux_example.sql",
				ObjectType: "index",
			},
		},
		{
			name: "CREATE UNIQUE NULL_FILTERED INDEX",
			args: args{"CREATE UNIQUE NULL_FILTERED INDEX UX_Example ON Example(ID)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE UNIQUE NULL_FILTERED INDEX UX_Example ON Example(ID)",
				Filename:   "ux_example.sql",
				ObjectType: "index",
			},
		},
		{
			name: "CREATE		UNIQUE  NULL_FILTERED   INDEX",
			args: args{"CREATE\t\tUNIQUE  NULL_FILTERED   INDEX UX_Example ON Example(ID)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE\t\tUNIQUE  NULL_FILTERED   INDEX UX_Example ON Example(ID)",
				Filename:   "ux_example.sql",
				ObjectType: "index",
			},
		},
		{
			name: "ALTER TABLE",
			args: args{"ALTER TABLE Singers ADD COLUMN Age INT64"},
			wantDdl: SchemaDDL{
				Statement:  "ALTER TABLE Singers ADD COLUMN Age INT64",
				Filename:   "singers.sql",
				ObjectType: "table",
			},
		},
		{
			name: "CREATE TABLE IF NOT EXISTS",
			args: args{"CREATE TABLE IF NOT EXISTS Singers (ID INT64) PRIMARY KEY(ID)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE TABLE IF NOT EXISTS Singers (ID INT64) PRIMARY KEY(ID)",
				Filename:   "singers.sql",
				ObjectType: "table",
			},
		},
		{
			name: "Metadata lookup for ALTER TABLE",
			args: args{"ALTER TABLE MyTable ADD COLUMN Foo STRING(MAX)"},
			// Passing objects map to verify metadata lookup
			wantDdl: SchemaDDL{
				Statement:  "ALTER TABLE MyTable ADD COLUMN Foo STRING(MAX)",
				Filename:   "mytable.sql",
				ObjectType: "table",
			},
		},
		{
			name: "CREATE VIEW IF NOT EXISTS",
			args: args{"CREATE VIEW IF NOT EXISTS MyView AS SELECT 1"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE VIEW IF NOT EXISTS MyView AS SELECT 1",
				Filename:   "myview.sql",
				ObjectType: "view",
			},
		},
		{
			name: "CREATE FUNCTION",
			args: args{"CREATE OR REPLACE FUNCTION MyFunction() RETURNS INT64 AS (1)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE OR REPLACE FUNCTION MyFunction() RETURNS INT64 AS (1)",
				Filename:   "myfunction.sql",
				ObjectType: "function",
			},
		},
		{
			name: "CREATE FUNCTION schema-qualified",
			args: args{"CREATE FUNCTION my_schema.AddTwo(x INT64) RETURNS INT64 AS (x * 2)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE FUNCTION my_schema.AddTwo(x INT64) RETURNS INT64 AS (x * 2)",
				Filename:   "my_schema.addtwo.sql",
				ObjectType: "function",
			},
		},
		{
			name: "CREATE FUNCTION schema-qualified with metadata",
			args: args{"CREATE FUNCTION my_schema.Multiply(x INT64, y INT64) RETURNS INT64 AS (x * y)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE FUNCTION my_schema.Multiply(x INT64, y INT64) RETURNS INT64 AS (x * y)",
				Filename:   "my_schema.multiply.sql",
				ObjectType: "function",
			},
		},
		{
			name: "CREATE SCHEMA",
			args: args{"CREATE SCHEMA my_schema"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE SCHEMA my_schema",
				Filename:   "my_schema.sql",
				ObjectType: "schema",
			},
		},
		{
			name: "CREATE PLACEMENT",
			args: args{"CREATE PLACEMENT my_placement OPTIONS (instance_partition = 'partition-1')"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE PLACEMENT my_placement OPTIONS (instance_partition = 'partition-1')",
				Filename:   "my_placement.sql",
				ObjectType: "placement",
			},
		},
		{
			name: "CREATE SYNONYM",
			args: args{"CREATE SYNONYM MySynonym FOR MyTable"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE SYNONYM MySynonym FOR MyTable",
				Filename:   "mysynonym.sql",
				ObjectType: "synonym",
			},
		},
		{
			name: "ALTER DATABASE ADD PROTO BUNDLE",
			args: args{"ALTER DATABASE db ADD PROTO BUNDLE (wrench.test.Type)"},
			wantDdl: SchemaDDL{
				Statement:  "ALTER DATABASE db ADD PROTO BUNDLE (wrench.test.Type)",
				Filename:   "bundle.sql",
				ObjectType: "proto_bundle",
			},
		},
		{
			name: "CREATE INDEX IF NOT EXISTS",
			args: args{"CREATE INDEX IF NOT EXISTS MyIndex ON MyTable(Col)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE INDEX IF NOT EXISTS MyIndex ON MyTable(Col)",
				Filename:   "myindex.sql",
				ObjectType: "index",
			},
		},
		{
			name: "CREATE CHANGE STREAM",
			args: args{"CREATE CHANGE STREAM MyStream FOR ALL"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE CHANGE STREAM MyStream FOR ALL",
				Filename:   "mystream.sql",
				ObjectType: "change_stream",
			},
		},
		{
			name: "CREATE SEQUENCE",
			args: args{"CREATE SEQUENCE MySequence OPTIONS (sequence_kind='bit_reversed_positive')"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE SEQUENCE MySequence OPTIONS (sequence_kind='bit_reversed_positive')",
				Filename:   "mysequence.sql",
				ObjectType: "sequence",
			},
		},
		{
			name: "CREATE SEARCH INDEX",
			args: args{"CREATE SEARCH INDEX MySearchIndex ON MyTable(Col) RETAIN 7 DAYS"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE SEARCH INDEX MySearchIndex ON MyTable(Col) RETAIN 7 DAYS",
				Filename:   "mysearchindex.sql",
				ObjectType: "search_index",
			},
		},
		{
			name: "CREATE PROPERTY GRAPH",
			args: args{"CREATE PROPERTY GRAPH MyGraph NODE TABLES (Singers)"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE PROPERTY GRAPH MyGraph NODE TABLES (Singers)",
				Filename:   "mygraph.sql",
				ObjectType: "property_graph",
			},
		},
		{
			name: "CREATE ROLE",
			args: args{"CREATE ROLE MyRole"},
			wantDdl: SchemaDDL{
				Statement:  "CREATE ROLE MyRole",
				Filename:   "myrole.sql",
				ObjectType: "database_role",
			},
		},
		{
			name:    "Empty statement",
			args:    args{""},
			wantErr: true,
		},
		{
			name:    "Unidentifiable statement",
			args:    args{"SELECT 1"},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var objects map[string]string
			if tt.name == "Metadata lookup for ALTER TABLE" {
				objects = map[string]string{"mytable": "table"}
			}
			gotDdl, err := parseDDL(tt.args.statement, objects)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseDDL() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(gotDdl, tt.wantDdl) {
				t.Errorf("parseDDL() gotDdl = %v, want %v", gotDdl, tt.wantDdl)
			}
		})
	}
}

func TestClient_RepairMigration(t *testing.T) {
	ctx := context.Background()
	client, done := testClientWithDatabase(t, ctx)
	defer done()

	// Create some successful migrations
	migrationDir := t.TempDir()
	newFile(t, migrationDir, "000001.sql", []byte(`ALTER TABLE Singers ADD COLUMN LastName STRING(MAX);`))
	newFile(t, migrationDir, "000002.sql", []byte(`ALTER TABLE Singers ALTER COLUMN LastName STRING(MAX) NOT NULL;`))

	// Run successful migrations
	err := migrateUpDir(t, ctx, client, migrationDir)
	require.NoError(t, err, "error running migrations")

	// Add a bad migration to the directory
	newFile(t, migrationDir, "000003.sql", []byte(`ALTER TABLE Singers DROP COLUMN SingerID; -- Attempt to drop PK`))

	// Make dirty with bad migration
	err = migrateUpDir(t, ctx, client, migrationDir)
	assert.EqualError(t, err, "Cannot drop key column SingerID from table Singers.")

	assertDirtyCount := func(isDirty bool, expected int64) {
		dirtyCount, err := spannerz.ReadColumnSQL[int64](ctx, client.spannerClient.Single(),
			fmt.Sprintf("select count(1) from SchemaMigrationsHistory where Dirty = %v", isDirty))
		assert.NoError(t, err)
		assert.EqualValues(t, expected, dirtyCount)
	}
	const dirty, clean = true, false
	assertDirtyCount(dirty, 1)
	assertDirtyCount(clean, 2)
	version, isDirty, err := client.GetSchemaMigrationVersion(ctx, migrationTable)
	assert.NoError(t, err)
	assert.EqualValues(t, 3, version) // failed on 3
	assert.True(t, isDirty)

	// is idempotent
	for i := 0; i < 2; i++ {
		// repair migration
		err = client.RepairMigration(ctx, migrationTable)
		assert.NoError(t, err)

		assertDirtyCount(dirty, 0)
		assertDirtyCount(clean, 2)
		version, isDirty, err = client.GetSchemaMigrationVersion(ctx, migrationTable)
		assert.NoError(t, err)
		assert.EqualValues(t, 2, version) // back to 2
		assert.False(t, isDirty)
	}
}

func Test_MigrationInfoString(t *testing.T) {
	tests := []struct {
		testName        string
		migrationInfo   MigrationsOutput
		exptectedOutput string
	}{
		{
			testName:        "no results",
			migrationInfo:   MigrationsOutput{},
			exptectedOutput: "",
		},
		{
			testName:        "unitiated results - panic resiliant",
			exptectedOutput: "",
		},
		{
			testName: "one result",
			migrationInfo: MigrationsOutput{
				"i-deleted-everything.sql": migrationInfo{
					RowsAffected: 2000,
				},
			},
			exptectedOutput: "Migration Information:\ni-deleted-everything.sql - rows affected: 2000\n",
		},
		{
			testName: "many results",
			migrationInfo: MigrationsOutput{
				"0001-i-am-a-cool-update.sql": migrationInfo{
					RowsAffected: 20,
				},
				"0002-not-as-cool-as-me.sql": migrationInfo{
					RowsAffected: 25,
				},
				"0003-i-deleted-everything.sql": migrationInfo{
					RowsAffected: 2000,
				},
			},
			exptectedOutput: "Migration Information:\n0001-i-am-a-cool-update.sql - rows affected: 20\n0002-not-as-cool-as-me.sql - rows affected: 25\n0003-i-deleted-everything.sql - rows affected: 2000\n",
		},
	}

	for _, test := range tests {
		output := test.migrationInfo.String()
		assert.Equal(t, test.exptectedOutput, output)
	}
}

func migrateUpDir(t *testing.T, ctx context.Context, client *Client, dir string, toSkip ...uint) error {
	t.Helper()
	migrations, err := LoadMigrations(dir, toSkip, false, PlaceholderOptions{})
	if err != nil {
		return err
	}

	_, err = client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, 1, nil, false)
	if err != nil {
		return err
	}

	return nil
}

func Test_parseDDL1(t *testing.T) {
	tests := map[string]struct {
		statement string
		wantDdl   SchemaDDL
		wantErr   assert.ErrorAssertionFunc
	}{
		"CREATE TABLE": {
			statement: "CREATE TABLE Example(ID string) PRIMARY KEY(ID)",
			wantDdl: SchemaDDL{
				Statement:  "CREATE TABLE Example(ID string) PRIMARY KEY(ID)",
				Filename:   "example.sql",
				ObjectType: "table",
			},
			wantErr: assert.NoError,
		},
		"CREATE INDEX": {
			statement: "CREATE INDEX IX_Example ON Example(ID)",
			wantDdl: SchemaDDL{
				Statement:  "CREATE INDEX IX_Example ON Example(ID)",
				Filename:   "ix_example.sql",
				ObjectType: "index",
			},
			wantErr: assert.NoError,
		},
		"CREATE NULL_FILTERED INDEX": {
			statement: "CREATE NULL_FILTERED INDEX IX_Example ON Example(ID)",
			wantDdl: SchemaDDL{
				Statement:  "CREATE NULL_FILTERED INDEX IX_Example ON Example(ID)",
				Filename:   "ix_example.sql",
				ObjectType: "index",
			},
			wantErr: assert.NoError,
		},
		"CREATE UNIQUE INDEX": {
			statement: "CREATE UNIQUE INDEX IX_Example ON Example(ID)",
			wantDdl: SchemaDDL{
				Statement:  "CREATE UNIQUE INDEX IX_Example ON Example(ID)",
				Filename:   "ix_example.sql",
				ObjectType: "index",
			},
			wantErr: assert.NoError,
		},
		"CREATE VIEW": {
			statement: "CREATE VIEW SingerNames\nSQL SECURITY INVOKER\nAS SELECT\n   Singers.SingerId AS SingerId,\n   Singers.FirstName || ' ' || Singers.LastName AS Name\nFROM Singers;",
			wantDdl: SchemaDDL{
				Statement:  "CREATE VIEW SingerNames\nSQL SECURITY INVOKER\nAS SELECT\n   Singers.SingerId AS SingerId,\n   Singers.FirstName || ' ' || Singers.LastName AS Name\nFROM Singers;",
				Filename:   "singernames.sql",
				ObjectType: "view",
			},
			wantErr: assert.NoError,
		},
		"CREATE FUNCTION": {
			statement: "CREATE OR REPLACE FUNCTION MyFunction() RETURNS INT64 AS (1)",
			wantDdl: SchemaDDL{
				Statement:  "CREATE OR REPLACE FUNCTION MyFunction() RETURNS INT64 AS (1)",
				Filename:   "myfunction.sql",
				ObjectType: "function",
			},
			wantErr: assert.NoError,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			gotDdl, err := parseDDL(tt.statement, nil)
			if !tt.wantErr(t, err, fmt.Sprintf("parseDDL(%v)", tt.statement)) {
				return
			}
			assert.Equalf(t, tt.wantDdl, gotDdl, "parseDDL(%v)", tt.statement)
		})
	}
}

func Test_convergentApply(t *testing.T) {
	// create a new "apply" function that executes each statement 11 times, the
	// first 10 times returning 100 rows and the 11th time returning 0 rows.
	newApplyFunc := func(t *testing.T) (func(context.Context, []string) (int64, error), *[]string) {
		var callHistory []string
		var mu sync.Mutex
		applyFn := func(_ context.Context, s []string) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, s, 1)
			callHistory = append(callHistory, s[0])

			if countOccurrences(callHistory, s[0]) > 10 {
				return 0, nil
			}

			// Return a static 100 "rows affected" per call the first 10 times
			return 100, nil
		}
		return applyFn, &callHistory
	}

	t.Run("CallsEachStatementUntilNoRowsUpdated", func(t *testing.T) {
		applyFn, callHistory := newApplyFunc(t)

		stmts := []string{"stmt1", "stmt2", "stmt3"}
		got, err := convergentApply(context.Background(), applyFn, stmts, 1)
		require.NoError(t, err)

		// Total number of rows should equal the number of times each statement was called
		expectedRowCount := 3000 // 3 statements * (10 calls * 100 row count + 1 call * 0 row count)
		assert.EqualValues(t, expectedRowCount, got)

		// Validate that each statement was called the expected number of times
		for _, stmt := range stmts {
			assert.Equal(t, 11, countOccurrences(*callHistory, stmt))
		}

		// Validate that calls were ordered with concurrency = 1
		assertOrdered(t, *callHistory)
	})

	t.Run("Concurrency>1", func(t *testing.T) {
		applyFn, callHistory := newApplyFunc(t)

		stmts := []string{"stmt1", "stmt2", "stmt3", "stmt4", "stmt5", "stmt6"}
		got, err := convergentApply(context.Background(), applyFn, stmts, 10)
		require.NoError(t, err)

		// Total number of rows should equal the number of times each statement was called
		expectedRowCount := 6000 // 6 statements * (10 calls * 100 row count + 1 call * 0 row count)
		assert.EqualValues(t, expectedRowCount, got)

		// Validate that each statement was called the expected number of times
		for _, stmt := range stmts {
			assert.Equal(t, 11, countOccurrences(*callHistory, stmt))
		}

		// Validate that calls were unordered with concurrency > 1
		assertNotOrdered(t, *callHistory)
	})

	t.Run("Error", func(t *testing.T) {
		applyFn := func(_ context.Context, s []string) (int64, error) {
			return 0, assert.AnError
		}
		got, err := convergentApply(context.Background(), applyFn, []string{"stmt1", "stmt2", "stmt3"}, 1)
		require.ErrorIs(t, err, assert.AnError)
		assert.Zero(t, got)
	})
}

func assertOrdered[T cmp.Ordered](t *testing.T, vs []T) {
	assert.True(t, isOrdered(vs), "slice is unordered: %v", vs)
}

func assertNotOrdered[T cmp.Ordered](t *testing.T, vs []T) {
	assert.False(t, isOrdered(vs), "slice is ordered: %v", vs)
}

func isOrdered[T cmp.Ordered](vs []T) bool {
	for i := 0; i < len(vs)-1; i++ {
		if vs[i] > vs[i+1] {
			return false
		}
	}
	return true
}

func countOccurrences(s []string, v string) int {
	var c int
	for _, i := range s {
		if i == v {
			c++
		}
	}
	return c
}

func Test_tokenize(t *testing.T) {
	tests := []struct {
		name string
		s    string
		want []string
	}{
		{
			name: "simple",
			s:    "CREATE TABLE Singers ( SingerId INT64 ) PRIMARY KEY ( SingerId )",
			want: []string{"CREATE", "TABLE", "Singers", "SingerId", "INT64", "PRIMARY", "KEY", "SingerId"},
		},
		{
			name: "escaped single quote",
			s:    "CREATE TABLE 'H''S' ( SingerId INT64 )",
			want: []string{"CREATE", "TABLE", "'H''S'", "SingerId", "INT64"},
		},
		{
			name: "escaped double quote",
			s:    "CREATE TABLE \"H\"\"S\" ( SingerId INT64 )",
			want: []string{"CREATE", "TABLE", "\"H\"\"S\"", "SingerId", "INT64"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, tokenize(tt.s), "tokenize(%v)", tt.s)
		})
	}
}

func newFile(t *testing.T, dir, fileName string, content []byte) {
	file, err := os.Create(filepath.Join(dir, fileName))
	require.NoError(t, err)
	defer func(file *os.File) { _ = file.Close() }(file)

	_, err = file.Write(content)
	require.NoError(t, err)
}

func TestClient_SetupMigrationLock(t *testing.T) {
	ctx := t.Context()
	client, done := testClientWithDatabase(t, ctx)
	defer done()

	const lockTable = "SchemaMigrationsLock"

	// Initial setup creates table and inserts NULL lock row.
	require.NoError(t, client.SetupMigrationLock(ctx, lockTable))

	// Re-running on an already-unlocked (NULL) row must succeed without decode errors.
	require.NoError(t, client.SetupMigrationLock(ctx, lockTable))

	// Acquire lock, then force-clear it via SetupMigrationLock.
	lock, err := client.GetMigrationLock(ctx, lockTable, "holder-1")
	require.NoError(t, err)
	require.True(t, lock.Success)

	require.NoError(t, client.SetupMigrationLock(ctx, lockTable))

	// Another process should now be able to acquire the cleared lock.
	lock2, err := client.GetMigrationLock(ctx, lockTable, "holder-2")
	require.NoError(t, err)
	defer lock2.Release()
	assert.True(t, lock2.Success)
	assert.Equal(t, "holder-2", lock2.LockIdentifier)
}

func TestClient_GetMigrationLock_ContentionAndCanceledContextRelease(t *testing.T) {
	ctx := t.Context()
	client, done := testClientWithDatabase(t, ctx)
	defer done()

	const lockTable = "SchemaMigrationsLock"
	require.NoError(t, client.SetupMigrationLock(ctx, lockTable))

	lockCtx, cancel := context.WithCancel(ctx)
	lock1, err := client.GetMigrationLock(lockCtx, lockTable, "proc-1")
	require.NoError(t, err)
	require.True(t, lock1.Success)
	assert.Equal(t, "proc-1", lock1.LockIdentifier)
	assert.False(t, lock1.Expiry.IsZero())

	// Second caller sees contention and its Release is a no-op.
	lock2, err := client.GetMigrationLock(ctx, lockTable, "proc-2")
	require.NoError(t, err)
	assert.False(t, lock2.Success)
	assert.Equal(t, "proc-1", lock2.LockIdentifier)
	lock2.Release()

	// Lock should still be held by proc-1 after lock2.Release().
	lock3, err := client.GetMigrationLock(ctx, lockTable, "proc-3")
	require.NoError(t, err)
	assert.False(t, lock3.Success)
	assert.Equal(t, "proc-1", lock3.LockIdentifier)

	// Canceling lock1's context before Release() must still release the lock.
	cancel()
	lock1.Release()

	lock4, err := client.GetMigrationLock(ctx, lockTable, "proc-4")
	require.NoError(t, err)
	defer lock4.Release()
	assert.True(t, lock4.Success)
	assert.Equal(t, "proc-4", lock4.LockIdentifier)
}

func TestClient_ApplyDML_BatchUpdate(t *testing.T) {
	ctx := t.Context()
	client, done := testClientWithDatabase(t, ctx)
	defer done()

	require.NoError(t, client.ApplyDDL(ctx, []string{
		"CREATE TABLE Items (ID INT64 NOT NULL, Name STRING(100)) PRIMARY KEY (ID)",
	}, nil))

	// Empty statements slice is a no-op.
	n, err := client.ApplyDML(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)

	// Single statement uses tx.Update.
	n, err = client.ApplyDML(ctx, []string{
		"INSERT INTO Items (ID, Name) VALUES (1, 'one')",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	// Multiple statements use tx.BatchUpdate and sum affected row counts.
	n, err = client.ApplyDML(ctx, []string{
		"INSERT INTO Items (ID, Name) VALUES (2, 'two')",
		"INSERT INTO Items (ID, Name) VALUES (3, 'three')",
		"UPDATE Items SET Name = 'updated' WHERE ID >= 2",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(4), n)
}

func TestClient_TruncateAllTables(t *testing.T) {
	ctx := t.Context()
	client, done := testClientWithDatabase(t, ctx)
	defer done()

	require.NoError(t, client.EnsureMigrationTable(ctx, "SchemaMigrations"))
	require.NoError(t, client.setSchemaMigrationVersion(ctx, 1, false, "SchemaMigrations"))
	require.NoError(t, client.ApplyDDL(ctx, []string{
		"CREATE TABLE Users (ID INT64 NOT NULL) PRIMARY KEY (ID)",
	}, nil))
	_, err := client.ApplyDML(ctx, []string{"INSERT INTO Users (ID) VALUES (1), (2)"})
	require.NoError(t, err)

	require.NoError(t, client.TruncateAllTables(ctx))

	count, err := spannerz.ReadColumnSQL[int64](ctx, client.spannerClient.Single(), "SELECT COUNT(*) FROM Users")
	require.NoError(t, err)
	assert.Equal(t, int64(0), count)

	v, dirty, err := client.GetSchemaMigrationVersion(ctx, "SchemaMigrations")
	require.NoError(t, err)
	assert.Equal(t, uint(1), v)
	assert.False(t, dirty)
}
