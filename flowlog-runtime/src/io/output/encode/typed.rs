//! Converting owned dataflow tuples into ordinary Rust values.
//!
//! [`TypedEncoder`] converts both rows and nested fields. Owned strings move
//! unchanged; interned and shared strings become owned, and floats lose
//! their wrappers.

use ordered_float::FloatCore;
use ordered_float::OrderedFloat;

use crate::adt::Adt;
use crate::intern::Symbol;
use crate::intern::resolve;
use crate::io::output::encode::Encode;
use crate::lite::Text;
use crate::row::for_each_row;
use crate::row::row_type;
use crate::row::row_value;

// =============================================================================
// TypedEncoder
// =============================================================================

/// Converts an owned value without cloning its owned fields.
///
/// Only interned and shared strings require a new allocation. Tuple conversions
/// preserve nesting and field order. Interned keys must belong to the runtime
/// interner.
#[derive(Debug)]
pub(in crate::io::output) struct TypedEncoder;

macro_rules! identity {
    ($($ty:ty),+ $(,)?) => {$(
        impl Encode<$ty> for TypedEncoder {
            type Output = $ty;

            #[inline]
            fn encode(&mut self, src: $ty) -> Self::Output {
                src
            }
        }
    )+};
}

identity!((), i8, i16, i32, i64, u8, u16, u32, u64, bool, String);

impl<A: Adt> Encode<A> for TypedEncoder {
    type Output = A;

    #[inline]
    fn encode(&mut self, src: A) -> Self::Output {
        src
    }
}

impl Encode<Symbol> for TypedEncoder {
    type Output = String;

    #[inline]
    fn encode(&mut self, src: Symbol) -> Self::Output {
        resolve(src).to_owned()
    }
}

impl Encode<Text> for TypedEncoder {
    type Output = String;

    #[inline]
    fn encode(&mut self, src: Text) -> Self::Output {
        String::from(src)
    }
}

impl<F: FloatCore> Encode<OrderedFloat<F>> for TypedEncoder {
    type Output = F;

    #[inline]
    fn encode(&mut self, src: OrderedFloat<F>) -> Self::Output {
        src.into_inner()
    }
}

macro_rules! encode_tuple {
    ($([$($row:ident)?] ($($field:ident $source:ident $index:tt),+))+) => {$(
        impl<$($field,)+> Encode<row_type!([$($row)?] $($field),+)> for TypedEncoder
        where
            $(TypedEncoder: Encode<$field>,)+
        {
            type Output = row_type!([$($row)?] $(<TypedEncoder as Encode<$field>>::Output),+);

            #[inline]
            fn encode(&mut self, src: row_type!([$($row)?] $($field),+)) -> Self::Output {
                row_value!([$($row)?] $(self.encode(src.$index)),+)
            }
        }
    )+};
}

for_each_row!(encode_tuple);

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use rstest::rstest;

    use super::*;
    use crate::adt::Sign;
    use crate::intern::intern;
    use crate::io::input::decode::Decode;
    use crate::row::Row13;

    #[rstest]
    #[case::i8(i8::MIN)]
    #[case::i16(i16::MIN)]
    #[case::i32(i32::MIN)]
    #[case::i64(i64::MIN)]
    #[case::u8(u8::MAX)]
    #[case::u16(u16::MAX)]
    #[case::u32(u32::MAX)]
    #[case::u64(u64::MAX)]
    #[case::true_value(true)]
    #[case::false_value(false)]
    fn primitive_values_are_unchanged<T>(#[case] value: T)
    where
        T: Copy + Debug + PartialEq,
        TypedEncoder: Encode<T, Output = T>,
    {
        assert_eq!(TypedEncoder.encode(value), value);
    }

    #[test]
    fn a_variant_is_unchanged() {
        assert_eq!(TypedEncoder.encode((Sign::Zer, 7)), (Sign::Zer, 7));
    }

    #[test]
    fn owned_strings_keep_their_allocations_in_nested_tuples() {
        let name = String::from("outer");
        let label = String::from("inner");
        let pointers = (name.as_ptr(), label.as_ptr());

        let row = TypedEncoder.encode((name, (label, OrderedFloat(2.5f64))));

        assert_eq!(row, (String::from("outer"), (String::from("inner"), 2.5)));
        assert_eq!((row.0.as_ptr(), row.1.0.as_ptr()), pointers);
    }

    #[test]
    fn interned_strings_become_independent_owned_values() {
        let key = intern("hello");
        let mut value = TypedEncoder.encode(key);
        value.push('!');
        assert_eq!(value, "hello!");
        assert_eq!(resolve(key), "hello");
    }

    #[rstest]
    #[case::negative_zero(-0.0)]
    #[case::finite(2.5)]
    #[case::infinity(f64::INFINITY)]
    #[case::negative_infinity(f64::NEG_INFINITY)]
    #[case::nan(f64::from_bits(0x7ff8_0000_0000_0042))]
    fn float64_conversion_preserves_bits(#[case] value: f64) {
        assert_eq!(
            TypedEncoder.encode(OrderedFloat(value)).to_bits(),
            value.to_bits()
        );
    }

    #[rstest]
    #[case::negative_zero(-0.0)]
    #[case::finite(2.5)]
    #[case::infinity(f32::INFINITY)]
    #[case::negative_infinity(f32::NEG_INFINITY)]
    #[case::nan(f32::from_bits(0x7fc0_0042))]
    fn float32_conversion_preserves_bits(#[case] value: f32) {
        assert_eq!(
            TypedEncoder.encode(OrderedFloat(value)).to_bits(),
            value.to_bits()
        );
    }

    #[test]
    fn nested_rows_roundtrip_through_typed_input() {
        let input = ((7i32, String::from("hello")), (2.5f64,), false);
        let tuple: ((i32, Symbol), (OrderedFloat<f64>,), bool) =
            Decode::decode(&input).expect("typed row");
        assert_eq!(
            TypedEncoder.encode(tuple),
            ((7, String::from("hello")), (2.5,), false)
        );
    }

    /// A row past the widest tuple converts each field as a tuple does: a
    /// symbol to its text and a float to its bits, in a row of the same
    /// width.
    #[test]
    fn a_wide_row_of_mixed_fields_roundtrips_through_typed_input() {
        let input = Row13(
            7i32,
            String::from("hello"),
            2.5f64,
            false,
            (1i64, String::from("nested")),
            5u8,
            6u16,
            7u32,
            8u64,
            9i8,
            10i16,
            1.5f32,
            String::from("last"),
        );
        type Stored = Row13<
            i32,
            Symbol,
            OrderedFloat<f64>,
            bool,
            (i64, Symbol),
            u8,
            u16,
            u32,
            u64,
            i8,
            i16,
            OrderedFloat<f32>,
            Symbol,
        >;
        let row: Stored = Decode::decode(&input).expect("typed row");
        assert_eq!(TypedEncoder.encode(row), input);
    }

    #[rstest]
    #[case::empty((), ())]
    #[case::single((7,), (7,))]
    #[case::twelve(
        (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11),
        (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11),
    )]
    #[case::thirteen(
        Row13(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12),
        Row13(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
    )]
    fn row_arity_boundaries_preserve_shape<T>(#[case] row: T, #[case] expected: T)
    where
        T: Debug + PartialEq,
        TypedEncoder: Encode<T, Output = T>,
    {
        assert_eq!(TypedEncoder.encode(row), expected);
    }
}
