//! Structured cache keys.
//!
//! An entry's identity is the pair `(type_id, segments)`. Prefix
//! invalidation matches only the segments and ignores the type id, so
//! `invalidate(["user"])` hits entries of every value type under that prefix.

use std::any::TypeId;
use std::fmt;
use std::sync::Arc;

use crate::Resource;

/// One structured segment of a [`QueryKey`].
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Segment {
    /// A string segment.
    Str(Arc<str>),
    /// An unsigned integer segment.
    U64(u64),
    /// A signed integer segment.
    I64(i64),
    /// A boolean segment.
    Bool(bool),
    /// An opaque byte segment.
    Bytes(Arc<[u8]>),
}

/// Structured cache key: a type namespace plus ordered segments.
///
/// Dynamic keys use the pair `(T, E)`. A [`Resource`] has its own namespace,
/// even when its segments and value types coincide with a dynamic key.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct QueryKey {
    /// Computed by the library, never trusted across the public trait boundary.
    type_id: TypeId,
    /// Structured segments; prefix matching operates on these.
    segments: Arc<[Segment]>,
}

impl QueryKey {
    /// Builds a key binding `segments` to the value types `(T, E)`.
    pub fn new<T: 'static, E: 'static>(segments: impl IntoSegments) -> Self {
        Self {
            type_id: TypeId::of::<(T, E)>(),
            segments: segments.into_segments().into(),
        }
    }

    pub(crate) fn dynamic<T: 'static, E: 'static>(key: impl IntoQueryKey<T, E>) -> Self {
        // A custom implementation may return a key for unrelated value types
        // or even clone a resource handle's key. Only reuse its segments.
        Self {
            type_id: TypeId::of::<(T, E)>(),
            segments: key.into_query_key().segments,
        }
    }

    pub(crate) fn resource<Q: Resource>(resource: &Q) -> Self {
        Self {
            type_id: Self::family::<Q>(),
            segments: resource.segments().into_segments().into(),
        }
    }

    pub(crate) fn family<Q: Resource>() -> TypeId {
        // A triple can never alias a dynamic key's pair.
        TypeId::of::<(Q, Q::Data, Q::ReadError)>()
    }

    pub(crate) fn belongs_to(&self, family: TypeId) -> bool {
        self.type_id == family
    }

    /// The ordered segments of this key.
    pub fn segments(&self) -> &[Segment] {
        &self.segments
    }

    /// Prefix match on segments only; the type id is ignored.
    pub(crate) fn matches_prefix(&self, prefix: &[Segment]) -> bool {
        self.segments.len() >= prefix.len() && self.segments[..prefix.len()] == *prefix
    }
}

impl fmt::Debug for QueryKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.segments.iter()).finish()
    }
}

/// Converts a value into one key [`Segment`].
pub trait IntoSegment {
    /// Performs the conversion.
    fn into_segment(self) -> Segment;
}

impl IntoSegment for Segment {
    fn into_segment(self) -> Segment {
        self
    }
}

impl IntoSegment for &str {
    fn into_segment(self) -> Segment {
        Segment::Str(Arc::from(self))
    }
}

impl IntoSegment for String {
    fn into_segment(self) -> Segment {
        Segment::Str(Arc::from(self))
    }
}

impl IntoSegment for Arc<str> {
    fn into_segment(self) -> Segment {
        Segment::Str(self)
    }
}

impl IntoSegment for u64 {
    fn into_segment(self) -> Segment {
        Segment::U64(self)
    }
}

impl IntoSegment for u32 {
    fn into_segment(self) -> Segment {
        Segment::U64(u64::from(self))
    }
}

impl IntoSegment for i64 {
    fn into_segment(self) -> Segment {
        Segment::I64(self)
    }
}

impl IntoSegment for i32 {
    fn into_segment(self) -> Segment {
        Segment::I64(i64::from(self))
    }
}

impl IntoSegment for bool {
    fn into_segment(self) -> Segment {
        Segment::Bool(self)
    }
}

impl IntoSegment for Vec<u8> {
    fn into_segment(self) -> Segment {
        Segment::Bytes(self.into())
    }
}

impl IntoSegment for &[u8] {
    fn into_segment(self) -> Segment {
        Segment::Bytes(Arc::from(self))
    }
}

/// Converts a value into a full ordered segment list — a key body or a prefix.
///
/// Implemented for `&str` / `String` (single segment), `Vec<Segment>`, and
/// tuples of up to eight [`IntoSegment`] elements.
pub trait IntoSegments {
    /// Performs the conversion.
    fn into_segments(self) -> Vec<Segment>;
}

impl IntoSegments for &str {
    fn into_segments(self) -> Vec<Segment> {
        vec![self.into_segment()]
    }
}

impl IntoSegments for String {
    fn into_segments(self) -> Vec<Segment> {
        vec![self.into_segment()]
    }
}

impl IntoSegments for Vec<Segment> {
    fn into_segments(self) -> Vec<Segment> {
        self
    }
}

macro_rules! impl_tuple_segments {
    ($($name:ident),+) => {
        impl<$($name: IntoSegment),+> IntoSegments for ($($name,)+) {
            fn into_segments(self) -> Vec<Segment> {
                #[allow(non_snake_case, reason = "tuple destructuring reuses the type parameter names")]
                let ($($name,)+) = self;
                vec![$($name.into_segment()),+]
            }
        }
    };
}

impl_tuple_segments!(A);
impl_tuple_segments!(A, B);
impl_tuple_segments!(A, B, C);
impl_tuple_segments!(A, B, C, D);
impl_tuple_segments!(A, B, C, D, E);
impl_tuple_segments!(A, B, C, D, E, F);
impl_tuple_segments!(A, B, C, D, E, F, G);
impl_tuple_segments!(A, B, C, D, E, F, G, H);

/// User-side key construction for the dynamic API. The client takes the
/// segments from the result and always supplies the actual `(T, E)` identity.
/// Use a [`Resource`] to additionally isolate keys by domain type.
pub trait IntoQueryKey<T: 'static, E: 'static> {
    /// Performs the conversion.
    fn into_query_key(self) -> QueryKey;
}

impl<T: 'static, E: 'static, K: IntoSegments> IntoQueryKey<T, E> for K {
    fn into_query_key(self) -> QueryKey {
        QueryKey::new::<T, E>(self)
    }
}

/// A key prefix for [`SwrClient::invalidate`](crate::SwrClient::invalidate).
pub trait IntoKeyPrefix {
    /// Performs the conversion.
    fn into_prefix(self) -> Vec<Segment>;
}

impl<K: IntoSegments> IntoKeyPrefix for K {
    fn into_prefix(self) -> Vec<Segment> {
        self.into_segments()
    }
}
