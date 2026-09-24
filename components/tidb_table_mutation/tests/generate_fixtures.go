// Copyright 2026 PingCAP, Inc.

// Run from the deployed TiDB source checkout:
// go run /path/to/tidb_table_mutation/tests/generate_fixtures.go > fixtures.json
// Current fixtures: tidb-cse edf6e21a4d1e8f4eb5f139c9807f3cf1a9af8bd1.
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
		rowV1           bool
		timestamp       bool
	}{
		{"char_bin", "utf8mb4_bin", mysql.TypeString, false, true, false, false},
		{"char_ci", "utf8mb4_general_ci", mysql.TypeString, false, true, false, false},
		{"varchar_bin", "utf8mb4_bin", mysql.TypeVarchar, false, true, false, false},
		{"checksum", "utf8mb4_bin", mysql.TypeString, true, true, false, false},
		{"char_bin_nonunique", "utf8mb4_bin", mysql.TypeString, false, false, false, false},
		{"char_ci_nonunique", "utf8mb4_general_ci", mysql.TypeString, false, false, false, false},
		{"varchar_bin_nonunique", "utf8mb4_bin", mysql.TypeVarchar, false, false, false, false},
		{"varchar_bin_timestamp", "utf8mb4_bin", mysql.TypeVarchar, false, true, false, true},
		{"v1_char_bin", "utf8mb4_bin", mysql.TypeString, false, true, true, false},
		{"v1_char_ci_nonunique", "utf8mb4_general_ci", mysql.TypeString, false, false, true, false},
		{"v1_varchar_bin_timestamp", "utf8mb4_bin", mysql.TypeVarchar, false, true, true, true},
	} {
		ft := types.NewFieldType(spec.tp)
		ft.SetCharset("utf8mb4")
		ft.SetCollate(spec.collation)
		ft.SetFlen(80)
		ft.SetFlag(mysql.NotNullFlag)
		col := &model.ColumnInfo{ID: 1, Name: ast.NewCIStr("User"), Offset: 0, FieldType: *ft, State: model.StatePublic}
		cols := []*model.ColumnInfo{col}
		colIDs := []int64{1}
		old := []types.Datum{types.NewStringDatum("old.Àlice ")}
		updated := []types.Datum{types.NewStringDatum("new.Àlice ")}
		if spec.tp == mysql.TypeString {
			old[0] = types.NewStringDatum("old.Àlice")
			updated[0] = types.NewStringDatum("new.Àlice")
		}
		if spec.timestamp {
			tsFt := types.NewFieldType(mysql.TypeTimestamp)
			tsFt.SetDecimal(6)
			tsFt.SetFlag(mysql.NotNullFlag)
			cols = append(cols, &model.ColumnInfo{ID: 2, Name: ast.NewCIStr("Password_timestamp"), Offset: 1, FieldType: *tsFt, State: model.StatePublic})
			colIDs = append(colIDs, 2)
			ts := types.NewTimeDatum(types.NewTime(types.FromDate(2026, 1, 1, 0, 0, 0, 123456), mysql.TypeTimestamp, 6))
			old = append(old, ts)
			updated = append(updated, ts)
		}
		idxCols := make([]*model.IndexColumn, 0, len(cols))
		for _, c := range cols {
			idxCols = append(idxCols, &model.IndexColumn{Name: c.Name, Offset: c.Offset, Length: -1})
		}
		idx := &model.IndexInfo{ID: 1, Name: ast.NewCIStr("idx"), Unique: spec.unique, State: model.StatePublic, Columns: idxCols}
		tbl := &model.TableInfo{ID: 42, Columns: cols, Indices: []*model.IndexInfo{idx}}
		h := kv.IntHandle(-17)
		var checksum rowcodec.Checksum
		if spec.checksum {
			checksum = rowcodec.RawChecksum{Handle: h}
		}
		encoder := rowcodec.Encoder{Enable: true}
		encodeRow := func(values []types.Datum) []byte {
			if spec.rowV1 {
				row, err := tablecodec.EncodeOldRow(time.UTC, values, colIDs, nil, nil)
				must(err)
				return row
			}
			row, err := encoder.Encode(time.UTC, colIDs, values, checksum, nil)
			must(err)
			return row
		}
		row := encodeRow(old)
		newRow := encodeRow(updated)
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
