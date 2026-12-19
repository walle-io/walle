//! Per-change routing chosen by a pipeline's `route` expressions.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// What a pipeline's `route` expressions chose for one change; the sink reads the fields it declared.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Route(pub BTreeMap<String, RouteValue>);

impl Route {
    /// The text value of `field`; `None` if absent or not text.
    pub fn text(&self, field: &str) -> Option<&str> {
        match self.0.get(field) {
            Some(RouteValue::Text(s)) => Some(s),
            _ => None,
        }
    }

    /// The map value of `field`; `None` if absent or not a map.
    pub fn map(&self, field: &str) -> Option<&BTreeMap<String, String>> {
        match self.0.get(field) {
            Some(RouteValue::Map(m)) => Some(m),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteValue {
    Text(String),
    Map(BTreeMap<String, String>),
}

/// The type of a route field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteKind {
    Text,
    Map,
}

/// A route field a sink kind declares it can consume.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteField {
    pub name: &'static str,
    pub kind: RouteKind,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_accessors_match_kind() {
        let route = Route(
            [
                ("topic".to_owned(), RouteValue::Text("orders".into())),
                (
                    "headers".to_owned(),
                    RouteValue::Map([("k".to_owned(), "v".to_owned())].into()),
                ),
            ]
            .into(),
        );
        assert_eq!(route.text("topic"), Some("orders"));
        assert_eq!(route.map("topic"), None);
        assert_eq!(route.map("headers").unwrap()["k"], "v");
        assert_eq!(route.text("headers"), None);
        assert_eq!(route.text("missing"), None);
        assert_eq!(route.map("missing"), None);
    }

    #[test]
    fn route_roundtrips_through_serde() {
        let route = Route(
            [
                ("topic".to_owned(), RouteValue::Text("orders".into())),
                (
                    "headers".to_owned(),
                    RouteValue::Map([("k".to_owned(), "v".to_owned())].into()),
                ),
            ]
            .into(),
        );
        let json = serde_json::to_string(&route).unwrap();
        assert_eq!(serde_json::from_str::<Route>(&json).unwrap(), route);
        let field = RouteField {
            name: "topic",
            kind: RouteKind::Text,
        };
        let json = serde_json::to_string(&field).unwrap();
        // A `&'static str` field deserializes from a `'static` input only.
        let json: &'static str = Box::leak(json.into_boxed_str());
        assert_eq!(serde_json::from_str::<RouteField>(json).unwrap(), field);
    }
}
