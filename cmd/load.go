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

package cmd

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/roryq/wrench/pkg/bigquery"
	"github.com/roryq/wrench/pkg/migration"
	"github.com/roryq/wrench/pkg/spanner"

	"github.com/spf13/cobra"
)

const (
	dirTable      = spanner.ObjectTypeTable
	dirStaticData = "static_data"
	dirIndex      = spanner.ObjectTypeIndex
)

type staticDataConfig struct {
	StaticDataTables []string
	CustomOrderBy    map[string]string
}

var loadCmd = &cobra.Command{
	Use:   "load",
	Short: "Load schema from server to file",
	RunE:  load,
}

var loadDiscreteCmd = &cobra.Command{
	Use:   "load-discrete",
	Short: "Load schema from server to discrete files per object",
	RunE:  loadDiscrete,
}

type schemaLoader interface {
	LoadDDL(ctx context.Context) ([]byte, error)
	LoadDDLs(ctx context.Context) ([]migration.SchemaDDL, error)
	Close() error
}

func newSchemaLoader(ctx context.Context, c *cobra.Command) (schemaLoader, []string, *spanner.Client, error) {
	selectedDriver, err := resolveDriver(c)
	if err != nil {
		return nil, nil, nil, err
	}

	if selectedDriver == driverBigQuery {
		client, err := newBigQueryClient(ctx, c)
		if err != nil {
			return nil, nil, nil, err
		}
		return client, bigquery.AllObjectTypes, nil, nil
	}

	client, err := newSpannerClient(ctx, c)
	if err != nil {
		return nil, nil, nil, err
	}
	spannerDirs := append([]string{dirStaticData}, spanner.AllObjectTypes...)
	return client, spannerDirs, client, nil
}

func load(c *cobra.Command, args []string) error {
	ctx := context.Background()

	loader, _, _, err := newSchemaLoader(ctx, c)
	if err != nil {
		return err
	}
	defer func() { _ = loader.Close() }()

	ddl, err := loader.LoadDDL(ctx)
	if err != nil {
		return &Error{
			err: err,
			cmd: c,
		}
	}

	err = os.WriteFile(schemaFilePath(c), ddl, 0o644)
	if err != nil {
		return &Error{
			err: err,
			cmd: c,
		}
	}

	return nil
}

func loadDiscrete(c *cobra.Command, args []string) error {
	ctx := context.Background()

	loader, objectTypes, spannerClient, err := newSchemaLoader(ctx, c)
	if err != nil {
		return err
	}
	defer func() { _ = loader.Close() }()

	// Validate static data config before mutating the output directory.
	config, err := readStaticDataTablesFile(staticDataTablesFilePath(c))
	if err != nil {
		return &Error{
			err: err,
			cmd: c,
		}
	}
	if spannerClient == nil && len(config.StaticDataTables) > 0 {
		return &Error{
			err: fmt.Errorf("static data export is not supported for the bigquery driver"),
			cmd: c,
		}
	}

	// load and write ddls
	ddls, err := loader.LoadDDLs(ctx)
	if err != nil {
		return &Error{
			err: err,
			cmd: c,
		}
	}

	if err := clearSchemaDir(c, objectTypes); err != nil {
		return &Error{
			err: err,
			cmd: c,
		}
	}
	for _, ddl := range ddls {
		if err := writeDDL(ddl, schemaDirPath(c)); err != nil {
			return &Error{
				err: err,
				cmd: c,
			}
		}
	}

	if spannerClient == nil {
		return nil
	}

	// load and write static data
	datas, err := spannerClient.LoadStaticDatas(ctx, config.StaticDataTables, config.CustomOrderBy)
	if err != nil {
		return &Error{
			err: err,
			cmd: c,
		}
	}
	for _, d := range datas {
		if err := writeData(d, schemaDirPath(c)); err != nil {
			return &Error{
				err: err,
				cmd: c,
			}
		}
	}

	return nil
}

func readStaticDataTablesFile(filePath string) (sdc staticDataConfig, err error) {
	filePath = path.Clean(filePath)
	if strings.HasSuffix(filePath, defaultStaticDataTablesFile) {
		// try both structured config or text file
		jsonPath := strings.ReplaceAll(filePath, defaultStaticDataTablesFile, "wrench.json")
		sdc, err = readJsonFile(jsonPath)
		if err == nil {
			return sdc, nil
		}
		txtPath := strings.ReplaceAll(filePath, defaultStaticDataTablesFile, "static_data_tables.txt")
		sdc.StaticDataTables, err = readTxtFile(txtPath)
	} else if strings.HasSuffix(filePath, ".json") {
		sdc, err = readJsonFile(filePath)
	} else if strings.HasSuffix(filePath, ".txt") {
		sdc.StaticDataTables, err = readTxtFile(filePath)
	}

	return sdc, err
}

func openFile(p string) (*os.File, error, func()) {
	f, err := os.Open(p)
	if os.IsNotExist(err) {
		return nil, nil, func() {}
	}
	if err != nil {
		return nil, err, func() {}
	}
	return f, err, func() { f.Close() }
}

func readJsonFile(filePath string) (staticDataConfig, error) {
	f, err, done := openFile(filePath)
	if err != nil {
		return staticDataConfig{}, err
	}
	defer done()
	bytes, err := io.ReadAll(f)
	if err != nil {
		return staticDataConfig{}, err
	}
	var d staticDataConfig
	err = json.Unmarshal(bytes, &d)
	return d, err
}

func readTxtFile(filePath string) ([]string, error) {
	f, err, done := openFile(filePath)
	if err != nil {
		return []string{}, err
	}
	defer done()
	scanner := bufio.NewScanner(f)
	tables := []string{}
	for scanner.Scan() {
		tables = append(tables, scanner.Text())
	}
	return tables, nil
}

func writeDDL(ddl migration.SchemaDDL, schemaDir string) error {
	parent := filepath.Join(schemaDir, ddl.ObjectType)
	file := filepath.Join(parent, ddl.Filename)
	if err := mkdir(parent); err != nil {
		return err
	}
	return os.WriteFile(file, []byte(ddl.Statement), 0o644)
}

func mkdir(parent string) error {
	_, err := os.Stat(parent)
	if os.IsNotExist(err) {
		err = os.MkdirAll(parent, 0o755)
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	return nil
}

func writeData(data spanner.StaticData, schemaDir string) error {
	parent := filepath.Join(schemaDir, dirStaticData)
	file := filepath.Join(parent, data.ToFileName())
	if err := mkdir(parent); err != nil {
		return err
	}
	return os.WriteFile(file, []byte(strings.Join(data.Statements, "\n")), 0o644)
}

func schemaDirPath(c *cobra.Command) string {
	return outputDirPath(c)
}

func clearSchemaDir(c *cobra.Command, dirs []string) error {
	for _, target := range dirs {
		path := filepath.Join(schemaDirPath(c), target)
		if err := os.RemoveAll(path); err != nil {
			return err
		}
	}

	return nil
}
