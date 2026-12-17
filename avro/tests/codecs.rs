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

use apache_avro::{
    Codec, DeflateSettings, Reader, Schema, Writer,
    types::{Record, Value},
};
use apache_avro_test_helper::TestResult;
use miniz_oxide::deflate::CompressionLevel;

#[test]
fn avro_4032_null_codec_settings() -> TestResult {
    avro_4032_codec_settings(Codec::Null)
}
#[test]
fn avro_4032_deflate_codec_settings() -> TestResult {
    avro_4032_codec_settings(Codec::Deflate(DeflateSettings::new(
        CompressionLevel::UberCompression,
    )))
}

#[test]
#[cfg(feature = "bzip")]
fn avro_4032_bzip_codec_settings() -> TestResult {
    use apache_avro::Bzip2Settings;
    use bzip2::Compression;
    let codec = Codec::Bzip2(Bzip2Settings::new(Compression::fast().level() as u8));
    avro_4032_codec_settings(codec)
}

#[test]
#[cfg(feature = "xz")]
fn avro_4032_xz_codec_settings() -> TestResult {
    use apache_avro::XzSettings;
    let codec = Codec::Xz(XzSettings::new(8));
    avro_4032_codec_settings(codec)
}

#[test]
#[cfg(feature = "zstandard")]
fn avro_4032_zstandard_codec_settings() -> TestResult {
    use apache_avro::ZstandardSettings;
    let compression_level = 13;
    let codec = Codec::Zstandard(ZstandardSettings::new(compression_level));
    avro_4032_codec_settings(codec)
}

#[test]
#[cfg(feature = "zstandard")]
fn zstandard_writer_multiple_blocks_and_reset() -> TestResult {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Writer<'static, Vec<u8>>>();

    let schema = Schema::Bytes;
    let values = vec![Value::Bytes(vec![1; 200]), Value::Bytes(vec![2; 500])];
    let mut writer = Writer::builder()
        .schema(&schema)
        .writer(Vec::new())
        .codec(Codec::Zstandard(apache_avro::ZstandardSettings::new(9)))
        .block_size(128)
        .build()?;
    for value in &values {
        writer.append_value_ref(value)?;
    }
    writer.flush()?;
    let decoded = Reader::new(writer.get_ref().as_slice())?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(decoded, values);

    writer.reset();
    let value = Value::Bytes(vec![3; 50]);
    writer.append_value_ref(&value)?;
    let output = writer.into_inner()?;
    let decoded = Reader::new(output.as_slice())?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(decoded, vec![value]);
    Ok(())
}

fn avro_4032_codec_settings(codec: Codec) -> TestResult {
    let schema = Schema::parse_str(
        r#"
        {
            "type": "record",
            "name": "Test",
            "fields": [
                {"name": "f1", "type": "int"},
                {"name": "f2", "type": "string"}
            ]
        }"#,
    )?;

    let mut writer = Writer::with_codec(&schema, Vec::new(), codec)?;
    let mut record = Record::new(writer.schema()).unwrap();
    record.put("f1", 27_i32);
    record.put("f2", "foo");
    writer.append_value(record)?;
    let input = writer.into_inner()?;
    let mut reader = Reader::new(&input[..])?;
    assert_eq!(
        reader.next().unwrap()?,
        Value::Record(vec![
            ("f1".to_string(), Value::Int(27)),
            ("f2".to_string(), Value::String("foo".to_string())),
        ])
    );
    assert!(reader.next().is_none());

    Ok(())
}
