// Copyright 2026 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use crate::{
    metrics::Metric, report::Reportable, report_influxdb::InfluxdbReportable,
    report_prometheus::PrometheusReportable,
};
use influx_db_client::{Point, Value};
use std::fmt::Write;

/// A metric that is always 1 and tells something about the node in its label.
pub struct Info {
    label: &'static str,
    value: &'static str,
}

impl Info {
    pub fn new(label: &'static str, value: &'static str) -> Self {
        Self { label, value }
    }
}

impl Metric for Info {
    fn get_type(&self) -> &str { "Info" }
}

impl Reportable for Info {
    fn get_value(&self) -> String { format!("{}={}", self.label, self.value) }

    fn get_value_with_group(&self, name: &str) -> String {
        format!("{}: {}", name, self.get_value())
    }
}

impl InfluxdbReportable for Info {
    fn add_field<'a>(
        &self, point: Point<'a>, prefix: Option<&String>,
    ) -> Point<'a> {
        let field = prefix.map_or_else(
            || self.label.to_string(),
            |prefix| format!("{}.{}", prefix, self.label),
        );
        point.add_field(field, Value::String(self.value.into()))
    }
}

impl PrometheusReportable for Info {
    fn write_prometheus(
        &self, name: &str, group: Option<&str>, buffer: &mut dyn Write,
    ) -> std::fmt::Result {
        let name = group
            .map_or_else(|| name.to_string(), |g| format!("{}_{}", g, name));
        writeln!(buffer, "# HELP {} {}", name, name)?;
        writeln!(buffer, "# TYPE {} gauge", name)?;
        writeln!(buffer, "{}{{{}={:?}}} 1", name, self.label, self.value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_prometheus() {
        let mut buffer = String::new();
        Info::new("role", "writer")
            .write_prometheus("node_info", None, &mut buffer)
            .unwrap();
        assert_eq!(
            buffer,
            "# HELP node_info node_info\n# TYPE node_info gauge\nnode_info{role=\"writer\"} 1\n"
        );
    }
}
