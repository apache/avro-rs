// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use apache_avro::{Reader, Schema, Writer, types::Value, writer::datum::GenericDatumWriter};
use apache_avro_test_helper::TestResult;
use std::io::Write;

/// Takes at most 7 bytes per call, like a socket or an encoder with a full buffer.
#[derive(Default)]
struct PartialWriter(Vec<u8>);

impl Write for PartialWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(&buf[..buf.len().min(7)])
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

const SCHEMA: &str = r#"{
    "type": "record",
    "name": "partial_writes",
    "fields": [
        {"name": "string", "type": "string"},
        {"name": "bytes", "type": "bytes"},
        {"name": "double", "type": "double"},
        {"name": "fixed", "type": {"type": "fixed", "name": "f", "size": 20}}
    ]
}"#;

fn record() -> Value {
    Value::Record(vec![
        ("string".into(), Value::String("a".repeat(100))),
        ("bytes".into(), Value::Bytes(vec![1; 100])),
        ("double".into(), Value::Double(1.5)),
        ("fixed".into(), Value::Fixed(20, vec![2; 20])),
    ])
}

#[test]
fn avro_rs_795_write_file_with_partial_writes() -> TestResult {
    let schema = Schema::parse_str(SCHEMA)?;
    let mut writer = Writer::new(&schema, PartialWriter::default())?;
    writer.append_value(record())?;
    writer.append_value(record())?;
    let bytes = writer.into_inner()?.0;

    let values = Reader::new(&bytes[..])?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(values, [record(), record()]);
    Ok(())
}

#[test]
fn avro_rs_795_write_datum_with_partial_writes() -> TestResult {
    let schema = Schema::parse_str(SCHEMA)?;
    let writer = GenericDatumWriter::builder(&schema).build()?;
    let mut expected = Vec::new();
    writer.write_value(&mut expected, record())?;
    let mut partial = PartialWriter::default();
    writer.write_value(&mut partial, record())?;

    assert_eq!(partial.0, expected);
    Ok(())
}
