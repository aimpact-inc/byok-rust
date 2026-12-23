//! How a typed payload reads and writes JSON. One definition serves both directions, and the
//! constructors that decoding uses are the only ones a sender has.

use super::format;
use super::json::{Json, MAX_DEPTH, Number, Object};
use std::fmt;
use std::ops::Deref;

/// The rule that a value broke.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Rule {
    #[error("is not JSON that this codec can hold: {0}")]
    Json(String),
    #[error("must be {0}")]
    Type(&'static str),
    #[error("is required")]
    Missing,
    #[error("is not a field of this object")]
    UnknownField,
    #[error("is not one of the values that v9 defines")]
    Vocabulary,
    #[error("must have {0} to {1} Unicode code points")]
    Length(usize, usize),
    #[error("must have at most {0} UTF-8 bytes")]
    Bytes(usize),
    #[error("must be {0}")]
    Format(&'static str),
    #[error("must be an integer from {0} to {1}")]
    Integer(i64, i64),
    #[error("must have {0} to {1} items")]
    Items(usize, usize),
    #[error("repeats an earlier item")]
    Duplicate,
    #[error("{0}")]
    Relation(&'static str),
    #[error("is not an admitted result schema: at `{pointer}`, {problem}")]
    ResultSchema {
        pointer: String,
        problem: &'static str,
    },
}

/// A payload broke a rule of wire v9.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PayloadError {
    path: String,
    rule: Rule,
}

impl PayloadError {
    /// The dotted path from the payload to the value, empty for the payload itself.
    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn rule(&self) -> &Rule {
        &self.rule
    }

    pub(super) fn at(mut self, field: impl fmt::Display) -> Self {
        self.path = if self.path.is_empty() {
            field.to_string()
        } else {
            format!("{field}.{}", self.path)
        };
        self
    }
}

impl From<Rule> for PayloadError {
    fn from(rule: Rule) -> Self {
        Self {
            path: String::new(),
            rule,
        }
    }
}

impl fmt::Display for PayloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.path.is_empty() {
            write!(f, "the payload {}", self.rule)
        } else {
            write!(f, "`{}` {}", self.path, self.rule)
        }
    }
}

impl std::error::Error for PayloadError {}

pub(super) type Result<T, E = PayloadError> = std::result::Result<T, E>;

pub(super) trait Wire: Sized {
    fn read(json: Json) -> Result<Self>;
    fn write(&self) -> Json;

    fn read_member(member: Option<Json>) -> Result<Self> {
        Self::read(member.ok_or(Rule::Missing)?)
    }

    fn write_member(&self) -> Option<Json> {
        Some(self.write())
    }
}

/// Fields that sit in an object beside others.
pub(super) trait Fields: Sized {
    fn take(object: &mut Object) -> Result<Self>;
    fn put(&self, object: &mut Object);
}

pub(super) fn object(json: Json) -> Result<Object> {
    let Json::Object(object) = json else {
        return Err(Rule::Type("an object").into());
    };
    Ok(object)
}

pub(super) fn member<T: Wire>(object: &mut Object, name: &str) -> Result<T> {
    T::read_member(object.take(name)).map_err(|error| error.at(name))
}

pub(super) fn put_member<T: Wire>(object: &mut Object, name: &str, value: &T) {
    if let Some(value) = value.write_member() {
        object.put(name, value);
    }
}

/// The `strict()` of zod: a control shape refuses what it does not know.
pub(super) fn refuse_unknown(object: &Object) -> Result<()> {
    match object.iter().next() {
        Some((name, _)) => Err(PayloadError::from(Rule::UnknownField).at(name)),
        None => Ok(()),
    }
}

impl<T: Wire> Wire for Option<T> {
    fn read(json: Json) -> Result<Self> {
        T::read(json).map(Some)
    }

    fn write(&self) -> Json {
        self.as_ref().map_or(Json::Null, Wire::write)
    }

    /// `null` is a value, so it reaches the reader of `T` and is refused there.
    fn read_member(member: Option<Json>) -> Result<Self> {
        member.map(T::read).transpose()
    }

    fn write_member(&self) -> Option<Json> {
        self.as_ref().map(Wire::write)
    }
}

impl<T: Wire> Wire for Box<T> {
    fn read(json: Json) -> Result<Self> {
        T::read(json).map(Self::new)
    }

    fn write(&self) -> Json {
        T::write(self)
    }
}

/// A field that must be present and may be `null`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nullable<T>(pub Option<T>);

impl<T: Wire> Wire for Nullable<T> {
    fn read(json: Json) -> Result<Self> {
        match json {
            Json::Null => Ok(Self(None)),
            value => T::read(value).map(Some).map(Self),
        }
    }

    fn write(&self) -> Json {
        self.0.as_ref().map_or(Json::Null, Wire::write)
    }
}

/// A finite number, as `z.number().finite()` reads it.
impl Wire for Number {
    fn read(json: Json) -> Result<Self> {
        let Json::Number(number) = json else {
            return Err(Rule::Type("a number").into());
        };
        Ok(number)
    }

    fn write(&self) -> Json {
        Json::Number(*self)
    }
}

/// Free-form JSON that sits `ABOVE` containers deep in its payload. Our decoder reads it there, so
/// a sender cannot build it deeper.
#[derive(Clone, Debug, PartialEq)]
pub struct FreeJson<const ABOVE: usize>(Json);

impl<const ABOVE: usize> FreeJson<ABOVE> {
    pub fn new(json: Json) -> Result<Self> {
        if deeper_than(&json, MAX_DEPTH - ABOVE) {
            let problem = format!("nested deeper than {MAX_DEPTH} levels");
            return Err(Rule::Json(problem).into());
        }
        Ok(Self(json))
    }

    pub fn json(&self) -> &Json {
        &self.0
    }
}

impl<const ABOVE: usize> Wire for FreeJson<ABOVE> {
    fn read(json: Json) -> Result<Self> {
        Self::new(json)
    }

    fn write(&self) -> Json {
        self.0.clone()
    }
}

pub(super) fn deeper_than(json: &Json, levels: usize) -> bool {
    let deeper = |child: &Json| deeper_than(child, levels - 1);
    match json {
        Json::Array(items) => levels == 0 || items.iter().any(deeper),
        Json::Object(object) => levels == 0 || object.iter().any(|(_, value)| deeper(value)),
        Json::Null | Json::Bool(_) | Json::Number(_) | Json::String(_) => false,
    }
}

impl Wire for Json {
    fn read(json: Json) -> Result<Self> {
        Ok(json)
    }

    fn write(&self) -> Json {
        self.clone()
    }
}

impl Wire for String {
    fn read(json: Json) -> Result<Self> {
        let Json::String(text) = json else {
            return Err(Rule::Type("a string").into());
        };
        Ok(text)
    }

    fn write(&self) -> Json {
        Json::String(self.clone())
    }
}

impl Wire for bool {
    fn read(json: Json) -> Result<Self> {
        let Json::Bool(value) = json else {
            return Err(Rule::Type("a boolean").into());
        };
        Ok(value)
    }

    fn write(&self) -> Json {
        Json::Bool(*self)
    }
}

impl<T: Wire> Wire for Vec<T> {
    fn read(json: Json) -> Result<Self> {
        let Json::Array(items) = json else {
            return Err(Rule::Type("an array").into());
        };
        let read = |(index, item)| T::read(item).map_err(|error| error.at(index));
        items.into_iter().enumerate().map(read).collect()
    }

    fn write(&self) -> Json {
        Json::Array(self.iter().map(Wire::write).collect())
    }
}

/// The literal `true`. An absent field is the only other form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct True;

impl Wire for True {
    fn read(json: Json) -> Result<Self> {
        if json == Json::Bool(true) {
            Ok(Self)
        } else {
            Err(Rule::Vocabulary.into())
        }
    }

    fn write(&self) -> Json {
        Json::Bool(true)
    }
}

/// `Number.MAX_SAFE_INTEGER`: a TypeScript peer cannot hold more.
pub const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// An integer between two bounds, both inside the safe integers of JavaScript.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Int<const MIN: i64, const MAX: i64>(i64);

pub type SafeInteger = Int<{ -MAX_SAFE_INTEGER }, MAX_SAFE_INTEGER>;
pub type Count = Int<0, MAX_SAFE_INTEGER>;
pub type Positive = Int<1, MAX_SAFE_INTEGER>;

impl<const MIN: i64, const MAX: i64> Int<MIN, MAX> {
    pub fn new(value: i64) -> Result<Self> {
        if (MIN..=MAX).contains(&value) {
            Ok(Self(value))
        } else {
            Err(Rule::Integer(MIN, MAX).into())
        }
    }

    pub fn get(self) -> i64 {
        self.0
    }
}

impl<const MIN: i64, const MAX: i64> Wire for Int<MIN, MAX> {
    fn read(json: Json) -> Result<Self> {
        let Json::Number(number) = json else {
            return Err(Rule::Type("a number").into());
        };
        // Every bound is a safe integer, so a double in range converts exactly.
        let value = number.get();
        if value.fract() == 0.0 && value.abs() <= MAX_SAFE_INTEGER as f64 {
            Self::new(value as i64)
        } else {
            Err(Rule::Integer(MIN, MAX).into())
        }
    }

    fn write(&self) -> Json {
        Json::Number(Number::integer(self.0))
    }
}

/// A list with a bounded number of items.
#[derive(Clone, Debug, PartialEq)]
pub struct List<T, const MIN: usize, const MAX: usize>(Vec<T>);

impl<T, const MIN: usize, const MAX: usize> List<T, MIN, MAX> {
    pub fn new(items: Vec<T>) -> Result<Self> {
        if (MIN..=MAX).contains(&items.len()) {
            Ok(Self(items))
        } else {
            Err(Rule::Items(MIN, MAX).into())
        }
    }
}

impl<T, const MIN: usize, const MAX: usize> Deref for List<T, MIN, MAX> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T: Wire, const MIN: usize, const MAX: usize> Wire for List<T, MIN, MAX> {
    fn read(json: Json) -> Result<Self> {
        Self::new(Vec::read(json)?)
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

/// A bounded list that refuses a repeated item instead of dropping it.
#[derive(Clone, Debug, PartialEq)]
pub struct UniqueList<T, const MIN: usize, const MAX: usize>(List<T, MIN, MAX>);

impl<T: PartialEq, const MIN: usize, const MAX: usize> UniqueList<T, MIN, MAX> {
    pub fn new(items: Vec<T>) -> Result<Self> {
        let items = List::new(items)?;
        match (1..items.len()).find(|index| items[..*index].contains(&items[*index])) {
            Some(index) => Err(PayloadError::from(Rule::Duplicate).at(index)),
            None => Ok(Self(items)),
        }
    }
}

impl<T, const MIN: usize, const MAX: usize> Deref for UniqueList<T, MIN, MAX> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T: Wire + PartialEq, const MIN: usize, const MAX: usize> Wire for UniqueList<T, MIN, MAX> {
    fn read(json: Json) -> Result<Self> {
        Self::new(Vec::read(json)?)
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

/// A rule between the fields of one object.
pub trait Check {
    fn check(&self) -> Result<(), PayloadError>;
}

/// An object whose fields passed [`Check`]. It cannot be changed afterwards.
#[derive(Clone, Debug, PartialEq)]
pub struct Checked<T>(T);

impl<T: Check> Checked<T> {
    pub fn new(value: T) -> Result<Self> {
        value.check()?;
        Ok(Self(value))
    }
}

impl<T> Checked<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for Checked<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Wire + Check> Wire for Checked<T> {
    fn read(json: Json) -> Result<Self> {
        Self::new(T::read(json)?)
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

/// Reads one field of a record. `..` in place of a name takes a group of fields.
macro_rules! take {
    ($object:ident, ..) => {
        $crate::v9::schema::Fields::take($object)?
    };
    ($object:ident, $wire:literal) => {
        $crate::v9::schema::member($object, $wire)?
    };
}

macro_rules! put {
    ($object:ident, $value:expr, ..) => {
        $crate::v9::schema::Fields::put($value, $object)
    };
    ($object:ident, $value:expr, $wire:literal) => {
        $crate::v9::schema::put_member($object, $wire, $value)
    };
}

/// An object. `strict` refuses unknown fields, `strip` drops them, and `group` is a run of fields
/// that several objects share. The order of the fields is the order on the wire.
macro_rules! record {
    (
        $(#[$meta:meta])* $mode:ident $name:ident {
            $($(#[$field_meta:meta])* $field:ident: $type:ty = $wire:tt,)*
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq)]
        pub struct $name {
            $($(#[$field_meta])* pub $field: $type,)*
        }

        impl $crate::v9::schema::Fields for $name {
            #[allow(unused_variables)]
            fn take(object: &mut $crate::v9::json::Object) -> $crate::v9::schema::Result<Self> {
                Ok(Self {
                    $($field: $crate::v9::schema::take!(object, $wire),)*
                })
            }

            #[allow(unused_variables)]
            fn put(&self, object: &mut $crate::v9::json::Object) {
                $($crate::v9::schema::put!(object, &self.$field, $wire);)*
            }
        }

        $crate::v9::schema::record!(@ $mode $name);
    };
    (@ group $name:ident) => {};
    (@ $mode:ident $name:ident) => {
        impl $crate::v9::schema::Wire for $name {
            fn read(json: $crate::v9::json::Json) -> $crate::v9::schema::Result<Self> {
                let mut object = $crate::v9::schema::object(json)?;
                let value = $crate::v9::schema::Fields::take(&mut object)?;
                $crate::v9::schema::record!(@@ $mode object);
                Ok(value)
            }

            fn write(&self) -> $crate::v9::json::Json {
                let mut object = $crate::v9::json::Object::default();
                $crate::v9::schema::Fields::put(self, &mut object);
                $crate::v9::json::Json::Object(object)
            }
        }
    };
    (@@ strict $object:ident) => { $crate::v9::schema::refuse_unknown(&$object)?; };
    (@@ strip $object:ident) => { drop($object); };
}

/// Objects that one field tells apart. The field comes first on the wire.
macro_rules! tagged {
    (
        $(#[$meta:meta])* $mode:ident $name:ident by $tag:literal {
            $($(#[$variant_meta:meta])* $variant:ident = $value:literal {
                $($(#[$field_meta:meta])* $field:ident: $type:ty = $wire:literal,)*
            })+
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq)]
        pub enum $name {
            $($(#[$variant_meta])* $variant { $($(#[$field_meta])* $field: $type,)* },)+
        }

        impl $name {
            /// The value of the field that tells the variants apart.
            pub fn tag(&self) -> &'static str {
                match self { $(Self::$variant { .. } => $value,)+ }
            }

            #[allow(dead_code)]
            pub(super) const TAGS: &'static [&'static str] = &[$($value,)+];
        }

        impl $crate::v9::schema::Wire for $name {
            fn read(json: $crate::v9::json::Json) -> $crate::v9::schema::Result<Self> {
                let mut object = $crate::v9::schema::object(json)?;
                let tag: String = $crate::v9::schema::member(&mut object, $tag)?;
                let value = match tag.as_str() {
                    $($value => Self::$variant {
                        $($field: $crate::v9::schema::member(&mut object, $wire)?,)*
                    },)+
                    _ => {
                        let error = $crate::v9::schema::PayloadError::from(
                            $crate::v9::schema::Rule::Vocabulary,
                        );
                        return Err(error.at($tag));
                    }
                };
                $crate::v9::schema::record!(@@ $mode object);
                Ok(value)
            }

            fn write(&self) -> $crate::v9::json::Json {
                let mut object = $crate::v9::json::Object::default();
                object.put($tag, $crate::v9::json::Json::String(self.tag().to_owned()));
                match self {
                    $(Self::$variant { $($field,)* } => {
                        $($crate::v9::schema::put_member(&mut object, $wire, $field);)*
                    })+
                }
                $crate::v9::json::Json::Object(object)
            }
        }
    };
}

/// A closed vocabulary: another value is refused.
macro_rules! closed {
    ($(#[$meta:meta])* $name:ident { $($(#[$variant_meta:meta])* $variant:ident = $value:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub enum $name { $($(#[$variant_meta])* $variant,)+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $value,)+ }
            }

            pub fn new(value: &str) -> $crate::v9::schema::Result<Self, $crate::v9::schema::PayloadError> {
                match value {
                    $($value => Ok(Self::$variant),)+
                    _ => Err($crate::v9::schema::Rule::Vocabulary.into()),
                }
            }
        }

        impl $crate::v9::schema::Wire for $name {
            fn read(json: $crate::v9::json::Json) -> $crate::v9::schema::Result<Self> {
                Self::new(&String::read(json)?)
            }

            fn write(&self) -> $crate::v9::json::Json {
                $crate::v9::json::Json::String(self.as_str().to_owned())
            }
        }
    };
}

/// A vocabulary that a newer peer may extend. A value this version does not know stays readable
/// as [`UnrecognizedToken`]. A token can be moved to another vocabulary that knows its text, so a
/// rule compares `as_str()` and not the variant.
macro_rules! open {
    ($(#[$meta:meta])* $name:ident { $($(#[$variant_meta:meta])* $variant:ident = $value:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        pub enum $name {
            $($(#[$variant_meta])* $variant,)+
            Unrecognized($crate::v9::schema::UnrecognizedToken),
        }

        impl $name {
            pub fn new(value: &str) -> $crate::v9::schema::Result<Self, $crate::v9::schema::PayloadError> {
                match value {
                    $($value => Ok(Self::$variant),)+
                    _ => $crate::v9::schema::UnrecognizedToken::new(value).map(Self::Unrecognized),
                }
            }

            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $value,)+
                    Self::Unrecognized(token) => token.as_str(),
                }
            }
        }

        impl $crate::v9::schema::Wire for $name {
            fn read(json: $crate::v9::json::Json) -> $crate::v9::schema::Result<Self> {
                Self::new(&String::read(json)?)
            }

            fn write(&self) -> $crate::v9::json::Json {
                $crate::v9::json::Json::String(self.as_str().to_owned())
            }
        }
    };
}

/// A well-formed token that this version does not know, exactly as the peer sent it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct UnrecognizedToken(String);

impl UnrecognizedToken {
    pub(super) fn new(value: &str) -> Result<Self> {
        format::matches(is_open_token(value), OPEN_TOKEN)?;
        Ok(Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub(super) const OPEN_TOKEN: &str =
    "a token of at most 64 lowercase letters, digits, `_` and `-` that starts with a letter";

pub(super) fn is_open_token(value: &str) -> bool {
    value.len() <= 64
        && value.starts_with(|first: char| first.is_ascii_lowercase())
        && value
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}

/// A string that passed its format.
macro_rules! text {
    ($($(#[$meta:meta])* $name:ident = $check:expr;)+) => {$(
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> $crate::v9::schema::Result<Self, $crate::v9::schema::PayloadError> {
                let check: fn(&str) -> std::result::Result<(), $crate::v9::schema::Rule> = $check;
                let value = value.into();
                check(&value)?;
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl $crate::v9::schema::Wire for $name {
            fn read(json: $crate::v9::json::Json) -> $crate::v9::schema::Result<Self> {
                Self::new(String::read(json)?)
            }

            fn write(&self) -> $crate::v9::json::Json {
                $crate::v9::json::Json::String(self.0.clone())
            }
        }
    )+};
}

pub(super) use {closed, open, put, record, tagged, take, text};
