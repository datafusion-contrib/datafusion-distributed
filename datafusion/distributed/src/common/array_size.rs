use datafusion::arrow::array::cast::AsArray;
use datafusion::arrow::array::{
    Array, GenericByteViewArray, GenericListArray, GenericListViewArray, OffsetSizeTrait,
    RecordBatch, RunArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{
    ByteViewType, DataType, Int16Type, Int32Type, Int64Type, RunEndIndexType, UnionMode,
};
use std::mem::size_of;

/// Returns the logical byte size of a [RecordBatch]'s slices, excluding unused backing-buffer
/// capacity.
pub(crate) fn record_batch_slice_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|col| array_slice_size(col.as_ref()))
        .sum()
}

/// Returns the logical byte size of an [Array]'s slice, excluding unused backing-buffer capacity.
///
/// Arrow's `ArrayData::get_slice_memory_size` counts the full capacity of every variadic buffer
/// retained by a zero-copy view slice (`Utf8View`, `BinaryView`). Here we instead count the
/// slice's view headers, the non-inlined bytes referenced by its views (matching the data size
/// after `gc()`), and its null bitmap, and recurse through nested types so views inside them are
/// measured the same way.
pub(crate) fn array_slice_size(array: &dyn Array) -> usize {
    if let Some(width) = array.data_type().primitive_width() {
        return array.len() * width + null_bitmap_size(array);
    }

    match array.data_type() {
        DataType::Utf8View => byte_view_slice_size(array.as_string_view()),
        DataType::BinaryView => byte_view_slice_size(array.as_binary_view()),
        DataType::Struct(_) => {
            null_bitmap_size(array)
                + array
                    .as_struct()
                    .columns()
                    .iter()
                    .map(|col| array_slice_size(col.as_ref()))
                    .sum::<usize>()
        }
        DataType::List(_) => list_slice_size(array.as_list::<i32>()),
        DataType::LargeList(_) => list_slice_size(array.as_list::<i64>()),
        DataType::ListView(_) => list_view_slice_size(array.as_list_view::<i32>()),
        DataType::LargeListView(_) => list_view_slice_size(array.as_list_view::<i64>()),
        DataType::FixedSizeList(_, _) => {
            null_bitmap_size(array) + array_slice_size(array.as_fixed_size_list().values().as_ref())
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            (map.len() + 1) * size_of::<i32>()
                + null_bitmap_size(array)
                + offset_sliced_size(map.len(), map.offsets(), map.entries())
        }
        DataType::Dictionary(_, _) => {
            let dict = array.as_any_dictionary();
            array_slice_size(dict.keys()) + array_slice_size(dict.values().as_ref())
        }
        DataType::Union(fields, mode) => {
            let union = array.as_union();
            let type_ids = union.len() * size_of::<i8>();
            let offsets = match mode {
                UnionMode::Sparse => 0,
                UnionMode::Dense => union.len() * size_of::<i32>(),
            };
            let children: usize = fields
                .iter()
                .map(|(type_id, _)| array_slice_size(union.child(type_id).as_ref()))
                .sum();
            type_ids + offsets + children
        }
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => run_slice_size(array.as_run::<Int16Type>()),
            DataType::Int32 => run_slice_size(array.as_run::<Int32Type>()),
            DataType::Int64 => run_slice_size(array.as_run::<Int64Type>()),
            _ => 0,
        },
        _ => array.to_data().get_slice_memory_size().unwrap_or(0),
    }
}

fn byte_view_slice_size<T: ByteViewType>(array: &GenericByteViewArray<T>) -> usize {
    let views_bytes = array.len() * size_of::<u128>();
    let data_bytes = if array.data_buffers().is_empty() {
        0
    } else {
        array.total_buffer_bytes_used()
    };
    views_bytes + data_bytes + null_bitmap_size(array)
}

fn list_slice_size<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> usize {
    (list.len() + 1) * size_of::<O>()
        + null_bitmap_size(list)
        + offset_sliced_size(list.len(), list.offsets(), list.values().as_ref())
}

fn list_view_slice_size<O: OffsetSizeTrait>(list: &GenericListViewArray<O>) -> usize {
    let values_size: usize = list
        .iter()
        .flatten()
        .map(|slice| array_slice_size(slice.as_ref()))
        .sum();
    list.len() * 2 * size_of::<O>() + null_bitmap_size(list) + values_size
}

fn run_slice_size<R: RunEndIndexType>(array: &RunArray<R>) -> usize {
    let values = array.values_slice();
    values.len() * size_of::<R::Native>() + array_slice_size(values.as_ref())
}

fn offset_sliced_size<O: OffsetSizeTrait>(
    len: usize,
    offsets: &OffsetBuffer<O>,
    values: &dyn Array,
) -> usize {
    let start = offsets[0].as_usize();
    let end = offsets[len].as_usize();
    if start == 0 && end == values.len() {
        array_slice_size(values)
    } else {
        let sliced = values.slice(start, end.saturating_sub(start));
        array_slice_size(sliced.as_ref())
    }
}

fn null_bitmap_size(array: &dyn Array) -> usize {
    if array.nulls().is_some() {
        array.len().div_ceil(8)
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        ArrayRef, BinaryViewArray, BooleanArray, DictionaryArray, FixedSizeListArray, Int32Array,
        Int64Array, ListArray, ListViewArray, MapArray, RunArray, StringArray, StringViewArray,
        StructArray, UnionArray,
    };
    use datafusion::arrow::buffer::ScalarBuffer;
    use datafusion::arrow::datatypes::{Field, Fields, UnionFields};
    use std::sync::Arc;

    #[test]
    fn sliced_string_view() {
        let slice = string_views(1000, 100).slice(10, 5);

        // Arrow's get_slice_memory_size retains the whole 1000 * 100 B backing buffer.
        assert!(slice.to_data().get_slice_memory_size().unwrap() >= 1000 * 100);
        // 5 views * (16 B header + 100 B payload), matching gc().
        assert_eq!(array_slice_size(&slice), 5 * (16 + 100));
        assert_eq!(
            array_slice_size(&slice),
            slice.gc().to_data().get_slice_memory_size().unwrap()
        );
    }

    #[test]
    fn sliced_binary_view() {
        let slice = binary_views(500, 80).slice(20, 3);

        assert!(slice.to_data().get_slice_memory_size().unwrap() >= 500 * 80);
        // 3 views * (16 B header + 80 B payload), matching gc().
        assert_eq!(array_slice_size(&slice), 3 * (16 + 80));
        assert_eq!(
            array_slice_size(&slice),
            slice.gc().to_data().get_slice_memory_size().unwrap()
        );
    }

    #[test]
    fn inlined_and_nullable_string_view() {
        let inlined = StringViewArray::from(vec![Some("short"), Some("12bytes_long"), None]);
        assert!(inlined.data_buffers().is_empty());
        // 3 * 16 B headers + 1 B null bitmap.
        assert_eq!(array_slice_size(&inlined), 3 * 16 + 1);

        let long = "a".repeat(50);
        let mixed = StringViewArray::from(vec![Some("tiny"), None, Some(long.as_str())]);
        // 3 * 16 B headers + 50 B non-inlined payload + 1 B null bitmap.
        assert_eq!(array_slice_size(&mixed), 3 * 16 + 50 + 1);
    }

    #[test]
    fn struct_with_sliced_view() {
        let array = StructArray::try_new(
            Fields::from(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("s", DataType::Utf8View, false),
            ]),
            vec![
                Arc::new(Int64Array::from_iter_values(0..4)),
                Arc::new(string_views(1000, 100).slice(0, 4)),
            ],
            None,
        )
        .unwrap();

        // 4 i64 values + 4 views.
        assert_eq!(array_slice_size(&array), 4 * 8 + 4 * (16 + 100));
    }

    #[test]
    fn sliced_list_with_views() {
        let list = ListArray::new(
            Arc::new(Field::new("item", DataType::Utf8View, false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(2, 500)),
            Arc::new(string_views(1000, 100)),
            None,
        );
        let slice = list.slice(10, 2);

        // 3 i32 offsets + 4 referenced views (2 rows * 2 items).
        assert_eq!(array_slice_size(&slice), 3 * 4 + 4 * (16 + 100));
    }

    #[test]
    fn sliced_list_view_with_views() {
        let list = ListViewArray::new(
            Arc::new(Field::new("item", DataType::Utf8View, false)),
            ScalarBuffer::from_iter((0..500).map(|i| i * 2)),
            ScalarBuffer::from_iter(std::iter::repeat_n(2i32, 500)),
            Arc::new(string_views(1000, 100)),
            None,
        );
        let slice = list.slice(10, 2);

        // 2 i32 offsets + 2 i32 sizes + 4 referenced views (2 rows * 2 items).
        assert_eq!(array_slice_size(&slice), 2 * 4 + 2 * 4 + 4 * (16 + 100));
        assert_eq!(array_slice_size(&list.slice(10, 0)), 0);
    }

    #[test]
    fn sliced_fixed_size_list_with_views() {
        let list = FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Utf8View, false)),
            2,
            Arc::new(string_views(1000, 100)),
            None,
        );
        let slice = list.slice(5, 2);

        // 4 referenced views (2 rows * 2 items).
        assert_eq!(array_slice_size(&slice), 4 * (16 + 100));
    }

    #[test]
    fn sliced_map_with_views() {
        let entries = StructArray::try_new(
            Fields::from(vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", DataType::Utf8View, false),
            ]),
            vec![
                Arc::new(Int32Array::from_iter_values(0..1000)),
                Arc::new(string_views(1000, 100)),
            ],
            None,
        )
        .unwrap();
        let map = MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(2, 500)),
            entries,
            None,
            false,
        );
        let slice = map.slice(10, 2);

        // 3 i32 offsets + 4 entries * (4 B key + 16 B view header + 100 B payload).
        assert_eq!(array_slice_size(&slice), 3 * 4 + 4 * (4 + 16 + 100));
    }

    #[test]
    fn dictionary_with_sliced_view_values() {
        let keys = Int32Array::from(vec![0, 1, 2, 3, 0, 1]);
        let values: ArrayRef = Arc::new(string_views(1000, 100).slice(0, 4));
        let dict = DictionaryArray::try_new(keys, values).unwrap();

        // 6 i32 keys + 4 dictionary view values.
        assert_eq!(array_slice_size(&dict), 6 * 4 + 4 * (16 + 100));
    }

    #[test]
    fn union_with_sliced_view() {
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("i", DataType::Int32, false),
                Field::new("s", DataType::Utf8View, false),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0i8, 1, 0, 1]),
            None,
            vec![
                Arc::new(Int32Array::from_iter_values(0..4)),
                Arc::new(string_views(1000, 100).slice(0, 4)),
            ],
        )
        .unwrap();

        // 4 i8 type_ids + 4 i32 values + 4 views.
        assert_eq!(array_slice_size(&union), 4 + 4 * 4 + 4 * (16 + 100));
    }

    #[test]
    fn sliced_run_end_encoded_with_views() {
        let run_ends = Int32Array::from_iter_values((1..=500).map(|i| i * 2));
        let values = string_views(500, 100);
        let ree = RunArray::try_new(&run_ends, &values).unwrap();
        // Logical indices 5..9 span runs [4..6), [6..8), [8..10) -> 3 physical runs.
        let slice = ree.slice(5, 4);

        // 3 i32 run ends + 3 referenced view values.
        assert_eq!(array_slice_size(&slice), 3 * 4 + 3 * (16 + 100));
        // Empty slice references no runs or values.
        assert_eq!(array_slice_size(&ree.slice(5, 0)), 0);
    }

    #[test]
    fn non_view_types_match_arrow_slice_memory_size() {
        let int64 = Int64Array::from(vec![Some(1), None, Some(3)]).slice(1, 2);
        let boolean = BooleanArray::from(vec![true, false, true, true]).slice(1, 3);
        let utf8 = StringArray::from(vec!["alpha", "beta", "gamma"]).slice(1, 2);

        for array in [&int64 as &dyn Array, &boolean, &utf8] {
            assert_eq!(
                array_slice_size(array),
                array.to_data().get_slice_memory_size().unwrap()
            );
        }
    }

    #[test]
    fn record_batch_sums_column_sizes() {
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..5)) as ArrayRef,
            ),
            ("s", Arc::new(string_views(1000, 100).slice(10, 5))),
        ])
        .unwrap();

        // 5 i64 values + 5 views.
        assert_eq!(record_batch_slice_size(&batch), 5 * 8 + 5 * (16 + 100));
    }

    fn string_views(count: usize, value_len: usize) -> StringViewArray {
        StringViewArray::from_iter_values((0..count).map(|i| format!("{i:0value_len$}")))
    }

    fn binary_views(count: usize, value_len: usize) -> BinaryViewArray {
        BinaryViewArray::from_iter_values((0..count).map(|i| vec![i as u8; value_len]))
    }
}
