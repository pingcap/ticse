use chrono;
// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.
use tidb_query_datatype::{
    codec::{
        mysql::{charset::CHARSET_BIN, Decimal, Duration, Json, Time, TimeType, VectorFloat32},
        table, Datum,
    },
    expr::EvalContext,
    FieldTypeFlag, FieldTypeTp,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DbInfo {
    #[serde(rename = "id")]
    pub id: i64,
    #[serde(rename = "db_name")]
    pub name: CiStr,
    pub charset: String,
    pub collate: String,
    #[serde(skip)]
    pub tables: Vec<TableInfo>,
    pub state: SchemaState,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CiStr {
    #[serde(rename = "O")]
    pub o: String,
    #[serde(rename = "L")]
    pub l: String,
}

pub const STATE_PUBLIC: SchemaState = SchemaState(5);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableInfo {
    pub id: i64,
    pub name: CiStr,
    pub charset: String,
    pub collate: String,
    pub cols: Option<Vec<ColumnInfo>>,
    pub index_info: Option<Vec<IndexInfo>>,
    pub state: SchemaState,
    pub pk_is_handle: bool,
    pub is_common_handle: bool,
    pub common_handle_version: u16,
    pub comment: String,
    pub partition: Option<PartitionInfo>,
    pub version: u16,
    pub is_columnar: bool,
    pub tiflash_replica: Option<TiFlashReplica>,
}

// TiFlashReplicaInfo means the columnar replica info.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TiFlashReplica {
    #[serde(rename = "Count")]
    pub count: u64,
    #[serde(rename = "LocationLabels")]
    pub location_labels: Vec<String>,
    #[serde(rename = "Available")]
    pub available: bool,
    #[serde(rename = "AvailablePartitionIDs")]
    pub available_partition_ids: Option<Vec<i64>>,
}

// ColumnInfo provides meta data describing of a table column.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ColumnInfo {
    pub id: i64,
    pub name: CiStr,
    pub offset: i64,
    pub origin_default: Option<String>,
    pub origin_default_bit: Option<String>, // base64 encoded string.
    pub default: Option<String>,
    pub default_bit: Option<String>, // base64 encoded string.
    // DefaultIsExpr is indicates the default value string is expr.
    pub default_is_expr: bool,
    pub generated_expr_string: String,
    pub generated_stored: bool,
    #[serde(rename = "type")]
    pub field_type: FieldType,
    pub state: SchemaState,
    pub comment: String,
    // A hidden column is used internally(expression index) and are not accessible by users.
    pub hidden: bool,
    // Version means the version of the column info.
    // Version = 0: For OriginDefaultValue and DefaultValue of timestamp column will stores the
    // default time in system time zone.              That is a bug if multiple TiDB servers in
    // different system time zone. Version = 1: For OriginDefaultValue and DefaultValue of
    // timestamp column will stores the default time in UTC time zone.              This will
    // fix bug in version 0. For compatibility with version 0, we add version field in column info
    // struct.
    pub version: u64,
}

impl ColumnInfo {
    pub fn get_zero_value(&self) -> Datum {
        let field_type_tp = FieldTypeTp::from_u8(self.field_type.tp as u8).unwrap();
        let field_flag = self.field_type.flag;
        match field_type_tp {
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong => {
                if field_flag as u32 & FieldTypeFlag::UNSIGNED.bits()
                    == FieldTypeFlag::UNSIGNED.bits()
                {
                    Datum::U64(0)
                } else {
                    Datum::I64(0)
                }
            }
            FieldTypeTp::Year => Datum::I64(0),
            FieldTypeTp::Float => Datum::F64(0.0),
            FieldTypeTp::Double => Datum::F64(0.0),
            FieldTypeTp::Date | FieldTypeTp::DateTime | FieldTypeTp::Timestamp => {
                Datum::Time(Time(0))
            }
            FieldTypeTp::NewDecimal => Datum::Dec(Decimal::zero()),
            FieldTypeTp::String => {
                let flen = self.field_type.flen;
                if flen > 0 && self.field_type.charset == CHARSET_BIN {
                    Datum::Bytes(vec![0; flen as usize])
                } else {
                    Datum::Bytes(vec![])
                }
            }
            FieldTypeTp::VarString | FieldTypeTp::VarChar | FieldTypeTp::TinyBlob => {
                Datum::Bytes(vec![])
            }
            FieldTypeTp::Duration => Datum::Dur(Duration::zero()),
            // FieldTypeTp::Bit => Datum::Bytes(vec![]),
            // FieldTypeTp::Set => Datum::Bytes(vec![]),
            // FieldTypeTp::Enum => Datum::Enum(Enum::new(vec![], 0)),
            FieldTypeTp::Json => Datum::Json(Json::none().unwrap()),
            FieldTypeTp::TiDbVectorFloat32 => {
                Datum::VectorFloat32(VectorFloat32::new(vec![]).unwrap())
            }
            _ => Datum::Bytes(vec![]),
        }
    }

    pub fn get_default_value(&self, is_origin: bool) -> tidb_query_datatype::codec::Result<Datum> {
        let field_type_tp = FieldTypeTp::from_u8(self.field_type.tp as u8).unwrap();
        let field_flag = self.field_type.flag;
        let default = if is_origin {
            &self.origin_default
        } else {
            &self.default
        };
        if self.default.is_none() {
            return Ok(Datum::Null);
        }
        let default = default.as_ref().unwrap();
        let mut ctx = EvalContext::default();
        Ok(match field_type_tp {
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong => {
                if field_flag as u32 & FieldTypeFlag::UNSIGNED.bits()
                    == FieldTypeFlag::UNSIGNED.bits()
                {
                    Datum::U64(default.parse::<u64>().map_err(|_| {
                        tidb_query_datatype::codec::Error::InvalidDataType(
                            "Invalid unsigned integer".to_string(),
                        )
                    })?)
                } else {
                    Datum::I64(default.parse::<i64>().map_err(|_| {
                        tidb_query_datatype::codec::Error::InvalidDataType(
                            "Invalid signed integer".to_string(),
                        )
                    })?)
                }
            }
            FieldTypeTp::Year => Datum::I64(default.parse::<i64>().map_err(|_| {
                tidb_query_datatype::codec::Error::InvalidDataType(
                    "Invalid signed integer".to_string(),
                )
            })?),
            FieldTypeTp::Float => Datum::F64(default.parse::<f64>().map_err(|_| {
                tidb_query_datatype::codec::Error::InvalidDataType("Invalid float".to_string())
            })?),
            FieldTypeTp::Double => Datum::F64(default.parse::<f64>().map_err(|_| {
                tidb_query_datatype::codec::Error::InvalidDataType("Invalid double".to_string())
            })?),
            FieldTypeTp::Date | FieldTypeTp::DateTime | FieldTypeTp::Timestamp => {
                let x = default.to_lowercase();
                if x == "current_timestamp" || x == "current_data" {
                    Datum::Time(
                        Time::parse_datetime(
                            &mut EvalContext::default(),
                            chrono::Utc::now()
                                .format("%Y-%m-%d %H:%M:%S")
                                .to_string()
                                .as_str(),
                            self.field_type.decimal as i8,
                            false,
                        )
                        .map_err(|_| {
                            tidb_query_datatype::codec::Error::InvalidDataType(
                                "Invalid datetime".to_string(),
                            )
                        })?,
                    )
                } else if x == "0000-00-00 00:00:00" {
                    Datum::Time(
                        Time::parse_from_i64(
                            &mut ctx,
                            0,
                            TimeType::try_from(field_type_tp).unwrap(),
                            self.field_type.decimal as i8,
                        )
                        .map_err(|_| {
                            tidb_query_datatype::codec::Error::InvalidDataType(
                                "Invalid datetime".to_string(),
                            )
                        })?,
                    )
                } else {
                    Datum::Time(
                        Time::parse(
                            &mut ctx,
                            default.as_str(),
                            TimeType::try_from(field_type_tp).unwrap(),
                            self.field_type.decimal as i8,
                            false,
                        )
                        .map_err(|_| {
                            tidb_query_datatype::codec::Error::InvalidDataType(
                                "Invalid datetime".to_string(),
                            )
                        })?,
                    )
                }
            }

            FieldTypeTp::NewDecimal => {
                let default = default.parse::<f64>().map_err(|_| {
                    tidb_query_datatype::codec::Error::InvalidDataType(
                        "Invalid decimal".to_string(),
                    )
                })?;
                Datum::Dec(Decimal::from_f64(default).map_err(|_| {
                    tidb_query_datatype::codec::Error::InvalidDataType(
                        "Invalid decimal".to_string(),
                    )
                })?)
            }
            FieldTypeTp::String => Datum::Bytes(default.as_bytes().to_vec()),
            FieldTypeTp::VarString | FieldTypeTp::VarChar | FieldTypeTp::TinyBlob => {
                Datum::Bytes(default.as_bytes().to_vec())
            }
            FieldTypeTp::Duration => {
                Datum::Dur(parse_duration(default.as_str()).map_err(|_| {
                    tidb_query_datatype::codec::Error::InvalidDataType(
                        "Invalid duration".to_string(),
                    )
                })?)
            }
            FieldTypeTp::Bit => self.get_zero_value(),
            // FieldTypeTp::Set => {
            //     // The default value is string
            //     Datum::Bytes(default.as_bytes().to_vec())
            // }
            // FieldTypeTp::Enum => Datum::Enum(Enum::new(vec![], 0)),
            FieldTypeTp::Json => self.get_zero_value(),
            FieldTypeTp::TiDbVectorFloat32 => self.get_zero_value(),
            _ => Datum::Bytes(vec![]),
        })
    }
}

fn parse_duration(input: &str) -> tidb_query_datatype::codec::Result<Duration> {
    let parts: Vec<&str> = input.split(':').collect();
    if parts.len() != 3 {
        return Err(tidb_query_datatype::codec::Error::InvalidDataType(
            "Invalid input: must be in the format HH:MM:SS".to_string(),
        ));
    }

    let hours = parts[0].parse::<i64>().map_err(|_| {
        tidb_query_datatype::codec::Error::InvalidDataType("Invalid hours".to_string())
    })?;
    let minutes = parts[1].parse::<u64>().map_err(|_| {
        tidb_query_datatype::codec::Error::InvalidDataType("Invalid minutes".to_string())
    })?;
    let seconds = parts[2].parse::<u64>().map_err(|_| {
        tidb_query_datatype::codec::Error::InvalidDataType("Invalid seconds".to_string())
    })?;

    if minutes >= 60 || seconds >= 60 {
        return Err(tidb_query_datatype::codec::Error::InvalidDataType(
            "Minutes and seconds must be less than 60".to_string(),
        ));
    }

    let secs = if hours < 0 {
        -hours * 3600 - minutes as i64 * 60 - seconds as i64
    } else {
        hours * 3600 + minutes as i64 * 60 + seconds as i64
    };

    Duration::from_secs(secs, 0)
}

fn datum_to_str_value(datum: &Datum) -> Option<String> {
    match datum {
        Datum::Null => None,
        Datum::I64(i) => Some(i.to_string()),
        Datum::U64(u) => Some(u.to_string()),
        Datum::F64(f) => Some(f.to_string()),
        Datum::Bytes(b) => Some(String::from_utf8_lossy(b).to_string()),
        Datum::Dur(d) => Some(d.to_string()),
        Datum::Dec(d) => Some(d.to_string()),
        Datum::Time(t) => Some(t.to_string()),
        Datum::Json(j) => Some(j.to_string()),
        Datum::Enum(e) => Some(e.to_string()),
        Datum::Set(s) => Some(s.to_string()),
        // TODO: Add support for other types
        _ => None,
    }
}

impl From<&tipb::ColumnInfo> for ColumnInfo {
    fn from(pb: &tipb::ColumnInfo) -> ColumnInfo {
        let mut default_val_slice = pb.get_default_val();
        let default_value = if default_val_slice.is_empty() {
            Datum::Null
        } else {
            table::decode_col_value(&mut default_val_slice, &mut EvalContext::default(), &pb)
                .unwrap()
        };
        let default_value_serde = datum_to_str_value(&default_value);

        let field_type = FieldType {
            tp: pb.get_tp() as i64,
            flag: pb.get_flag() as u64,
            flen: pb.get_column_len() as i64,
            decimal: pb.get_decimal() as i64,
            elems: Some(pb.get_elems().iter().cloned().collect::<Vec<String>>()),
            array: Some(pb.get_elems().len() > 0),
            ..Default::default()
        };
        ColumnInfo {
            id: pb.get_column_id(),
            field_type,
            default: default_value_serde,
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexInfo {
    pub id: i64,
    pub idx_name: CiStr,
    pub tbl_name: CiStr,
    pub idx_cols: Vec<IndexColumn>,
    pub state: SchemaState,
    pub is_unique: bool,
    pub is_primary: bool,
    pub is_invisible: bool,
    pub is_global: bool,
    pub mv_index: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexColumn {
    pub name: CiStr,
    pub offset: isize,
    // Length of prefix when using column prefix
    // for indexing;
    // UnspecifedLength if not using prefix indexing
    pub length: isize,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct FieldType {
    pub tp: i64,
    pub flag: u64,
    pub flen: i64,
    pub decimal: i64,
    pub charset: String,
    pub collate: String,
    pub elems: Option<Vec<String>>, // replace `()` with the appropriate type
    pub elems_is_binary_lit: Option<Vec<bool>>, // replace `()` with the appropriate type
    pub array: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SchemaState(u8);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionType(usize);

// PartitionInfo provides table partition info.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionInfo {
    #[serde(rename = "type")]
    pub type_: PartitionType,
    pub expr: String,
    pub columns: Option<Vec<CiStr>>,
    // User may already create table with partition but table partition is not
    // yet supported back then. When Enable is true, write/read need use tid
    // rather than pid.
    pub enable: bool,
    pub definitions: Vec<PartitionDefinition>,
    // AddingDefinitions is filled when adding a partition that is in the mid state.
    pub adding_definitions: Option<Vec<PartitionDefinition>>,
    // DroppingDefinitions is filled when dropping a partition that is in the mid state.
    pub dropping_definitions: Option<Vec<PartitionDefinition>>,
    pub states: Option<Vec<PartitionState>>,
    pub num: u64,
}

// PartitionState is the state of the partition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionState {
    pub id: i64,
    pub state: SchemaState,
}

// PartitionDefinition defines a single partition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionDefinition {
    pub id: i64,
    pub name: CiStr,
    pub less_than: Option<Vec<String>>,
    pub in_values: Option<Vec<Vec<String>>>,
    pub comment: Option<String>,
}

// SchemaDiff contains the schema modification at a particular schema version.
// It is used to reduce schema reload cost.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaDiff {
    pub version: i64,
    #[serde(rename = "type")]
    pub action_type: ActionType,
    pub schema_id: i64,
    pub table_id: i64,
    pub old_table_id: i64,
    pub old_schema_id: i64,
    pub regenerate_schema_map: bool,
    pub affected_opts: Option<Vec<AffectedOption>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionType(u8);

// AffectedOption is used when a ddl affects multi tables.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AffectedOption {
    pub schema_id: i64,
    pub table_id: i64,
    pub old_table_id: i64,
    pub old_schema_id: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SchemaVersionResponse {
    pub version: i64,
    pub schemas: Vec<TableInfo>,
}
