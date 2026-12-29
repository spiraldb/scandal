//! Generate the actual wire formats, including list order and partition field IDs.
use std::sync::Arc;

use apache_avro::{Schema as AvroSchema, Writer, types::Value as AvroValue};
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::Encoding;
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;
use scandal_next::plan::Plan;
use scandal_next_iceberg::PuffinDv;
use scandal_next_iceberg::metadata::{SnapshotSelector, TableMetadata};
use serde_json::{Value, json};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

pub const TABLE: &[u8] = br#"{
    "format-version":3,"table-uuid":"test","next-row-id":100000,
    "current-schema-id":1,"current-snapshot-id":10,
    "snapshots":[{"snapshot-id":10,"manifest-list":"list","schema-id":1,"sequence-number":3}],
    "partition-specs":[{"spec-id":0,"fields":[
        {"field-id":1000,"source-id":4,"name":"p","transform":"identity"}]}],
    "properties":{"schema.name-mapping.default":"[{\"field-id\":1,\"names\":[\"old\"]}]"},
    "schemas":[{"schema-id":1,"fields":[
        {"id":1,"name":"x","type":"long","required":true},
        {"id":2,"name":"y","type":"int","required":false},
        {"id":3,"name":"z","type":"int","required":true,"initial-default":13},
        {"id":4,"name":"part","type":"int","required":true}]}]
}"#;

const LIST: &str = r#"{"type":"record","name":"manifest_file","fields":[
    {"name":"manifest_path","type":"string"},{"name":"manifest_length","type":"long"},
    {"name":"partition_spec_id","type":"int"},{"name":"content","type":"int"},
    {"name":"sequence_number","type":"long"},{"name":"added_snapshot_id","type":"long"}]}"#;

const MANIFEST: &str = r#"{"type":"record","name":"entry","fields":[
    {"name":"status","type":"int"},
    {"name":"data_file","type":{"type":"record","name":"file","fields":[
        {"name":"content","type":"int"},{"name":"file_format","type":"string"},
        {"name":"file_path","type":"string"},{"name":"record_count","type":"long"},
        {"name":"file_size_in_bytes","type":"long"},
        {"name":"partition","type":{"type":"record","name":"partition","fields":[
            {"name":"renamed","type":"int","field-id":1000}]}},
        {"name":"referenced_data_file","type":["null","string"]},
        {"name":"content_offset","type":["null","long"]},{"name":"content_size_in_bytes","type":["null","long"]},
        {"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"bound",
            "fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]}
    ]}}
]}"#;

fn avro(schema: &str, rows: Vec<Value>) -> Vec<u8> {
    let schema = AvroSchema::parse_str(schema).unwrap();
    let mut writer = Writer::new(&schema, Vec::new()).unwrap();
    for row in rows {
        writer
            .append_value(AvroValue::try_from(row).unwrap().resolve(&schema).unwrap())
            .unwrap();
    }
    writer.into_inner().unwrap()
}

pub(crate) fn parquet(
    columns: Vec<(&str, Option<i32>, ArrayRef)>,
    group: usize,
    delta: bool,
) -> Vec<u8> {
    let mut fields = vec![];
    let mut arrays = vec![];
    for (name, id, array) in columns {
        let mut field = Field::new(name, array.data_type().clone(), name == "before");
        if let Some(id) = id {
            field
                .metadata_mut()
                .insert("PARQUET:field_id", id.to_string());
        }
        fields.push(field);
        arrays.push(array);
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    let mut props = WriterProperties::builder().set_max_row_group_row_count(Some(group));
    if delta {
        props = props
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::DELTA_BINARY_PACKED);
    }
    let props = props.build();
    let mut writer = ArrowWriter::try_new(vec![], batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

pub type Row = (i64, Option<i32>, i32, i32);

#[derive(Default)]
pub struct Table {
    pub bucket: bool,
    pub delta: bool,
    pub objects: Vec<Vec<u8>>,
    pub data: Vec<Value>,
    pub deletes: Vec<Value>,
}

impl Table {
    pub fn data(
        &mut self,
        rows: &[Row],
        group: usize,
        narrow: bool,
        mapped: bool,
        stored: bool,
    ) -> usize {
        let id = self.objects.len();
        let x: ArrayRef = if narrow {
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|r| r.0 as i32),
            ))
        } else {
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)))
        };
        let mut columns = vec![("old", (!mapped).then_some(1), x)];
        if stored {
            let y = Int32Array::from_iter(rows.iter().map(|r| r.1));
            let z = Int32Array::from_iter_values(rows.iter().map(|r| r.2));
            columns.insert(0, ("before", Some(2), Arc::new(y)));
            columns.push(("z", Some(3), Arc::new(z)));
        }
        let bytes = parquet(columns, group, self.delta);
        let min = rows.iter().map(|r| r.0).min().unwrap();
        let bound = if narrow {
            (min as i32).to_le_bytes().to_vec()
        } else {
            min.to_le_bytes().to_vec()
        };
        self.data.push(json!({"status":1,"data_file":{
            "content":0,"file_format":"PARQUET","file_path":id.to_string(),
            "record_count":rows.len(),"file_size_in_bytes":bytes.len(),"partition":{"renamed":rows[0].3},
            "referenced_data_file":null,"content_offset":null,"content_size_in_bytes":null,
            "lower_bounds":[{"key":1,"value":bound}]}}));
        self.objects.push(bytes);
        id
    }

    pub fn vector(&mut self, file: usize, part: i32, rows: &[u64]) -> usize {
        let bitmap = rows.iter().copied().collect::<RoaringTreemap>();
        let blob = PuffinDv::encode(&bitmap).unwrap();
        let id = self.objects.len();
        self.deletes.push(json!({"status":1,"data_file":{
            "content":1,"file_format":"PUFFIN","file_path":id.to_string(),
            "record_count":rows.len(),"file_size_in_bytes":blob.len()+8,"partition":{"renamed":part},
            "referenced_data_file":file.to_string(),"content_offset":4,"content_size_in_bytes":blob.len(),
            "lower_bounds":[]}}));
        self.objects
            .push([b"PFA1".as_slice(), &blob, b"PFA1"].concat());
        id
    }

    pub fn positions(&mut self, part: i32, target: Option<usize>, rows: &[(usize, u64)]) -> usize {
        self.position_groups(part, target, rows, 7)
    }
    pub fn position_groups(
        &mut self,
        part: i32,
        target: Option<usize>,
        rows: &[(usize, u64)],
        group: usize,
    ) -> usize {
        let names = StringArray::from_iter_values(rows.iter().map(|r| r.0.to_string()));
        let pos = Int64Array::from_iter_values(rows.iter().map(|r| r.1 as i64));
        let bytes = parquet(
            vec![
                ("file_path", Some(2147483546), Arc::new(names)),
                ("pos", Some(2147483545), Arc::new(pos)),
            ],
            group,
            false,
        );
        let id = self.objects.len();
        self.deletes.push(json!({"status":1,"data_file":{
            "content":1,"file_format":"PARQUET","file_path":id.to_string(),
            "record_count":rows.len(),"file_size_in_bytes":bytes.len(),"partition":{"renamed":part},
            "referenced_data_file":target.map(|x| x.to_string()),"content_offset":null,
            "content_size_in_bytes":null,"lower_bounds":[]}}));
        self.objects.push(bytes);
        id
    }

    pub fn plan(&self, session: &VortexSession) -> VortexResult<Arc<Plan>> {
        self.snapshot(session, 10)
    }

    pub fn snapshot(&self, session: &VortexSession, id: u64) -> VortexResult<Arc<Plan>> {
        self.with_metadata(session, id, serde_json::from_slice(TABLE).unwrap())
    }

    pub fn with_metadata(
        &self,
        session: &VortexSession,
        id: u64,
        mut metadata: Value,
    ) -> VortexResult<Arc<Plan>> {
        if self.bucket {
            metadata["partition-specs"][0]["fields"][0]["source-id"] = json!(1);
            metadata["partition-specs"][0]["fields"][0]["transform"] = json!("bucket[37]");
            metadata["schemas"][0]["fields"][3]["initial-default"] = json!(1);
        }
        metadata["current-snapshot-id"] = json!(id);
        metadata["snapshots"][0]["snapshot-id"] = json!(id);
        let mut selected = TableMetadata::parse(&serde_json::to_vec(&metadata).unwrap())?
            .select(SnapshotSelector::Current)?;
        let mut bytes = vec![avro(MANIFEST, self.data.clone())];
        if !self.deletes.is_empty() {
            bytes.push(avro(MANIFEST, self.deletes.clone()));
        }
        let list = avro(LIST, bytes.iter().enumerate().map(|(i, data)| json!({
            "manifest_path":format!("m{i}"),"manifest_length":data.len(),"partition_spec_id":0,
            "content":i,"sequence_number":3,"added_snapshot_id":id
        })).collect());
        let manifests = selected
            .manifests(&list)?
            .iter()
            .zip(bytes)
            .rev()
            .map(|(m, bytes)| m.decode(&bytes))
            .collect::<VortexResult<_>>()?;
        scandal_next_iceberg::plan_with_formats(
            selected,
            manifests,
            |path| Ok(path.parse().unwrap()),
            session,
            &scandal_next::format::Formats::new()
                .file(scandal_next_parquet::Parquet)
                .file(scandal_next_vortex::Vortex)
                .file(scandal_next_arrow::Arrow)
                .file(scandal_next_lance::Lance)
                .file(scandal_next_tablet::Tablet),
        )
    }
}
