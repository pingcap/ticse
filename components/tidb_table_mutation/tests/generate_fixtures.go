// Copyright 2026 PingCAP, Inc.

// Run from the deployed TiDB source checkout:
// go run /path/to/tidb_table_mutation/tests/generate_fixtures.go > fixtures.json
// Initial fixtures: tidb-cse f917a6027109f1c84c88cd8292224f543d40f24c.
package main

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	ast "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
)

type fixture struct {
	Name       string `json:"name"`
	Row        string `json:"row"`
	UpdatedRow string `json:"updated_row"`
	IndexKey   string `json:"index_key"`
	IndexValue string `json:"index_value"`
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	collate.SetNewCollationEnabledForTest(true)
	var fixtures []fixture
	for _, spec := range []struct {
		name, collation string
		tp              byte
		checksum        bool
		unique          bool
	}{
		{"char_bin", "utf8mb4_bin", mysql.TypeString, false, true},
		{"char_ci", "utf8mb4_general_ci", mysql.TypeString, false, true},
		{"varchar_bin", "utf8mb4_bin", mysql.TypeVarchar, false, true},
		{"checksum", "utf8mb4_bin", mysql.TypeString, true, true},
		{"char_bin_nonunique", "utf8mb4_bin", mysql.TypeString, false, false},
		{"char_ci_nonunique", "utf8mb4_general_ci", mysql.TypeString, false, false},
		{"varchar_bin_nonunique", "utf8mb4_bin", mysql.TypeVarchar, false, false},
	} {
		ft := types.NewFieldType(spec.tp)
		ft.SetCharset("utf8mb4")
		ft.SetCollate(spec.collation)
		ft.SetFlen(80)
		ft.SetFlag(mysql.NotNullFlag)
		col := &model.ColumnInfo{ID: 1, Name: ast.NewCIStr("User"), Offset: 0, FieldType: *ft, State: model.StatePublic}
		idx := &model.IndexInfo{ID: 1, Name: ast.NewCIStr("idx"), Unique: spec.unique, State: model.StatePublic, Columns: []*model.IndexColumn{{Name: col.Name, Offset: 0, Length: -1}}}
		tbl := &model.TableInfo{ID: 42, Columns: []*model.ColumnInfo{col}, Indices: []*model.IndexInfo{idx}}
		h := kv.IntHandle(-17)
		var checksum rowcodec.Checksum
		if spec.checksum {
			checksum = rowcodec.RawChecksum{Handle: h}
		}
		encoder := rowcodec.Encoder{Enable: true}
		old := []types.Datum{types.NewStringDatum("old.Àlice ")}
		updated := []types.Datum{types.NewStringDatum("new.Àlice ")}
		if spec.tp == mysql.TypeString {
			old[0] = types.NewStringDatum("old.Àlice")
			updated[0] = types.NewStringDatum("new.Àlice")
		}
		row, err := encoder.Encode(time.UTC, []int64{1}, old, checksum, nil)
		must(err)
		newRow, err := encoder.Encode(time.UTC, []int64{1}, updated, checksum, nil)
		must(err)
		updated[0].SetCollation(spec.collation)
		key, _, err := tablecodec.GenIndexKey(time.UTC, tbl, idx, 42, updated, h, nil)
		must(err)
		value, err := tablecodec.GenIndexValuePortal(time.UTC, tbl, idx, types.NeedRestoredData(ft), spec.unique, false, updated, h, 0, nil, nil)
		must(err)
		fixtures = append(fixtures, fixture{spec.name, hex.EncodeToString(row), hex.EncodeToString(newRow), hex.EncodeToString(key), hex.EncodeToString(value)})
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", "  ")
	must(e.Encode(fixtures))
}
