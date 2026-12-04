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

//! The encodings the schema-aware serializer can write.
//!
//! The serializer decides which Avro value a serde call becomes, an [`Encoding`] decides how that
//! value is written. Every method returns the number of bytes it wrote.

use std::io::Write;

use crate::{
    AvroResult, Schema,
    error::Details,
    util::{zig_i32, zig_i64},
};

#[derive(Clone, Copy)]
pub enum BlockKind {
    Array,
    Map,
}

pub trait Encoding {
    /// What a serializer keeps of an open union branch to close it after the value.
    type Branch: Copy;
    /// What a serializer keeps of an open array or map to write between and after its items.
    type Block: Copy;

    /// The [`Branch`](Self::Branch) of a value that is not part of a union.
    const NO_BRANCH: Self::Branch;
    /// Arrays and maps are written in blocks that start with their number of items.
    const BLOCKS: bool;

    fn write_null<W: Write>(writer: &mut W) -> AvroResult<usize>;
    fn write_boolean<W: Write>(writer: &mut W, value: bool) -> AvroResult<usize>;
    fn write_int<W: Write>(writer: &mut W, value: i32) -> AvroResult<usize>;
    fn write_long<W: Write>(writer: &mut W, value: i64) -> AvroResult<usize>;
    fn write_float<W: Write>(writer: &mut W, value: f32) -> AvroResult<usize>;
    fn write_double<W: Write>(writer: &mut W, value: f64) -> AvroResult<usize>;
    fn write_bytes<W: Write>(writer: &mut W, value: &[u8]) -> AvroResult<usize>;
    fn write_string<W: Write>(writer: &mut W, value: &str) -> AvroResult<usize>;
    fn write_fixed<W: Write>(writer: &mut W, value: &[u8]) -> AvroResult<usize>;
    fn write_enum<W: Write>(writer: &mut W, index: usize, symbol: &str) -> AvroResult<usize>;

    /// `branch` must be the variant as written in the union, so a reference keeps its name.
    fn start_union_branch<W: Write>(
        writer: &mut W,
        index: usize,
        branch: &Schema,
    ) -> AvroResult<(usize, Self::Branch)>;
    fn end_union_branch<W: Write>(writer: &mut W, branch: Self::Branch) -> AvroResult<usize>;

    fn start_record<W: Write>(writer: &mut W) -> AvroResult<usize>;
    /// Fields are written in schema order, `position` is the index of the field in the record.
    fn start_record_field<W: Write>(
        writer: &mut W,
        position: usize,
        name: &str,
    ) -> AvroResult<usize>;
    fn end_record<W: Write>(writer: &mut W) -> AvroResult<usize>;

    /// `len` is only `None` for an encoding without [`BLOCKS`](Self::BLOCKS).
    fn start_block<W: Write>(
        writer: &mut W,
        kind: BlockKind,
        len: Option<usize>,
    ) -> AvroResult<(usize, Self::Block)>;
    /// Called before every array item and every map key.
    fn start_block_item<W: Write>(writer: &mut W, block: &mut Self::Block) -> AvroResult<usize>;
    fn end_map_key<W: Write>(writer: &mut W) -> AvroResult<usize>;
    fn end_block<W: Write>(writer: &mut W, block: Self::Block) -> AvroResult<usize>;
}

/// The binary encoding.
pub enum Binary {}

impl Encoding for Binary {
    type Branch = ();
    type Block = ();

    const NO_BRANCH: Self::Branch = ();
    const BLOCKS: bool = true;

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
    fn start_union_branch<W: Write>(
        writer: &mut W,
        index: usize,
        _: &Schema,
    ) -> AvroResult<(usize, Self::Branch)> {
        Ok((zig_i32(index as i32, writer)?, ()))
    }

    #[inline]
    fn end_union_branch<W: Write>(_: &mut W, (): Self::Branch) -> AvroResult<usize> {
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

#[inline]
pub(crate) fn write_raw<W: Write>(writer: &mut W, bytes: &[u8]) -> AvroResult<usize> {
    writer.write_all(bytes).map_err(Details::WriteBytes)?;
    Ok(bytes.len())
}
