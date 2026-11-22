//! Sink kinds compiled into this binary.

use walle_core::sink::SinkRegistry;
use walle_sink_stdout::StdoutSinkFactory;

pub fn default_sink_registry() -> SinkRegistry {
    let mut registry = SinkRegistry::default();
    registry.register(Box::new(StdoutSinkFactory));
    registry
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_has_stdout() {
        assert_eq!(default_sink_registry().kinds(), vec!["stdout"]);
    }
}
