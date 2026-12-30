//! Machine-checked proofs. Run them with `cargo kani --lib`. An ordinary build leaves them out.
//!
//! A merge keeps, field by field, the edit that wins over all others. These proofs show that the
//! edits of a field always have one winner, for every time, device, number and mix of types. So the
//! result cannot depend on the order in which copies are merged, or on how often.
//!
//! Text, bytes and lists are compared by the standard library, which the proofs trust. They cover
//! only empty ones and ones with a single character, byte or item.

use crate::record::Cell;
use crate::value::{Unknown, Value};

fn any_text() -> String {
    let c: u8 = kani::any();
    kani::assume(c.is_ascii());
    if kani::any() {
        String::new()
    } else {
        String::from(char::from(c))
    }
}

fn any_value() -> Value {
    match kani::any::<u8>() {
        0 => Value::Null,
        1 => Value::Bool(kani::any()),
        2 => Value::Int(kani::any()),
        3 => Value::Float(f64::from_bits(kani::any())),
        4 => Value::Text(any_text()),
        5 => Value::Bytes(if kani::any() {
            vec![]
        } else {
            vec![kani::any()]
        }),
        6 => Value::List(if kani::any() {
            vec![]
        } else {
            vec![String::new()]
        }),
        kind => Value::Unknown(Unknown::new(
            kind,
            if kani::any() {
                vec![]
            } else {
                vec![kani::any()]
            },
        )),
    }
}

fn any_cell() -> Cell {
    Cell {
        time: kani::any(),
        device: kani::any(),
        value: Value::Int(kani::any()),
    }
}

/// Two values are in one order, and only equal if they are the same down to the last bit.
#[kani::proof]
#[kani::unwind(3)]
fn two_values_have_one_order() {
    let (a, b) = (any_value(), any_value());
    let same = match (&a, &b) {
        (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
        (a, b) => a == b,
    };
    assert!(a.order(&b) == b.order(&a).reverse());
    assert!(a.order(&b).is_eq() == same);
}

#[kani::proof]
#[kani::unwind(3)]
fn three_values_have_one_order() {
    let (a, b, c) = (any_value(), any_value(), any_value());
    if a.order(&b).is_ge() && b.order(&c).is_ge() {
        assert!(a.order(&c).is_ge());
    }
}

/// Of two edits one wins, unless they are the same.
#[kani::proof]
#[kani::unwind(17)]
fn of_two_edits_one_wins() {
    let (a, b) = (any_cell(), any_cell());
    assert!(!(a.wins_over(&b) && b.wins_over(&a)));
    assert!((a.wins_over(&b) || b.wins_over(&a)) != (a == b));
}

/// Three edits cannot beat each other in a circle.
#[kani::proof]
#[kani::unwind(17)]
fn three_edits_have_no_circle() {
    let (a, b, c) = (any_cell(), any_cell(), any_cell());
    if a.wins_over(&b) && b.wins_over(&c) {
        assert!(a.wins_over(&c));
    }
}
