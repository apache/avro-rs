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

use crate::serde::ser_schema::{BlockKind, Encoding, write_raw};
use crate::util::{zig_i32, zig_i64};
use crate::{AvroResult, Schema};
use std::io::Write;

/// The binary encoding.
pub enum Binary {}

impl Encoding for Binary {
    type Variant = ();
    type Block = ();

    const NO_VARIANT: Self::Variant = ();
    const ENCODING_USES_BLOCKS: bool = true;

    #[inline]
    fn write_null<W: Write>(_: &mut W) -> AvroResult<usize> {
        Ok(0)
    }

    #[inline]
    fn write_boolean<W: Write>(writer: &mut W, value: bool) -> AvroResult<usize> {
        write_raw(writer, &[u8::from(value)])
    }

    #[inline]
    fn write_int<W: Write>(writer: &mut W, value: i32) -> AvroResult<usize> {
        zig_i32(value, writer)
    }

    #[inline]
    fn write_long<W: Write>(writer: &mut W, value: i64) -> AvroResult<usize> {
        zig_i64(value, writer)
    }

    #[inline]
    fn write_float<W: Write>(writer: &mut W, value: f32) -> AvroResult<usize> {
        write_raw(writer, &value.to_le_bytes())
    }

    #[inline]
    fn write_double<W: Write>(writer: &mut W, value: f64) -> AvroResult<usize> {
        write_raw(writer, &value.to_le_bytes())
    }

    #[inline]
    fn write_bytes<W: Write>(writer: &mut W, value: &[u8]) -> AvroResult<usize> {
        Ok(zig_i64(value.len() as i64, &mut *writer)? + write_raw(writer, value)?)
    }

    #[inline]
    fn write_string<W: Write>(writer: &mut W, value: &str) -> AvroResult<usize> {
        Self::write_bytes(writer, value.as_bytes())
    }

    #[inline]
    fn write_fixed<W: Write>(writer: &mut W, value: &[u8]) -> AvroResult<usize> {
        write_raw(writer, value)
    }

    #[inline]
    fn write_enum<W: Write>(writer: &mut W, index: usize, _: &str) -> AvroResult<usize> {
        zig_i32(index as i32, writer)
    }

    #[inline]
    fn start_union_variant<W: Write>(
        writer: &mut W,
        index: usize,
        _: &Schema,
    ) -> AvroResult<(usize, Self::Variant)> {
        Ok((zig_i32(index as i32, writer)?, ()))
    }

    #[inline]
    fn end_union_variant<W: Write>(_: &mut W, (): Self::Variant) -> AvroResult<usize> {
        Ok(0)
    }

    #[inline]
    fn start_record<W: Write>(_: &mut W) -> AvroResult<usize> {
        Ok(0)
    }

    #[inline]
    fn start_record_field<W: Write>(_: &mut W, _: usize, _: &str) -> AvroResult<usize> {
        Ok(0)
    }

    #[inline]
    fn end_record<W: Write>(_: &mut W) -> AvroResult<usize> {
        Ok(0)
    }

    #[inline]
    fn start_block<W: Write>(
        writer: &mut W,
        _: BlockKind,
        len: Option<usize>,
    ) -> AvroResult<(usize, Self::Block)> {
        // `end_block` always writes the zero block, so only a non-empty block gets its size
        match len {
            Some(len) if len != 0 => Ok((zig_i64(len as i64, writer)?, ())),
            _ => Ok((0, ())),
        }
    }

    #[inline]
    fn start_block_item<W: Write>(_: &mut W, (): &mut Self::Block) -> AvroResult<usize> {
        Ok(0)
    }

    #[inline]
    fn end_map_key<W: Write>(_: &mut W) -> AvroResult<usize> {
        Ok(0)
    }

    #[inline]
    fn end_block<W: Write>(writer: &mut W, (): Self::Block) -> AvroResult<usize> {
        // Write the zero directly instead of through zig_i64 which does a lot of extra work
        write_raw(writer, &[0])
    }
}
