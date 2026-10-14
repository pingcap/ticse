// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    fmt,
    fmt::{Display, Formatter},
};

use crate::{Config, Resource, Usages};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Scope {
    Global,
    Keyspace { keyspace_id: u32 },
    Region { keyspace_id: u32, region_id: u64 },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Severity {
    #[default]
    Normal,
    Stressed,
    Critical,
    Exhausted,
}

#[derive(Debug, Clone, Copy)]
pub struct SeverityThreshold {
    pub stressed: f64,
    pub critical: f64,
    pub exhausted: f64,
}

impl Default for SeverityThreshold {
    fn default() -> SeverityThreshold {
        SeverityThreshold {
            stressed: 0.4,
            critical: 0.7,
            exhausted: 0.9,
        }
    }
}

impl SeverityThreshold {
    pub(crate) fn from_config(config: &Config) -> SeverityThreshold {
        SeverityThreshold {
            stressed: config.severity_threshold_stressed,
            critical: config.severity_threshold_critical,
            exhausted: config.severity_threshold_exhausted,
        }
    }
}

impl Severity {
    pub(crate) fn get_severity(ratio: f64, severity_threshold: SeverityThreshold) -> Severity {
        let mut severity = Severity::Normal;
        if ratio >= severity_threshold.exhausted {
            severity = Severity::Exhausted;
        } else if ratio >= severity_threshold.critical {
            severity = Severity::Critical;
        } else if ratio >= severity_threshold.stressed {
            severity = Severity::Stressed;
        }
        severity
    }

    pub(crate) fn is_abnormal(&self) -> bool {
        !self.eq(&Severity::Normal)
    }
}

impl Display for Severity {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Severity::Normal => {
                write!(f, "Normal")?;
            }
            Severity::Stressed => {
                write!(f, "Stressed")?;
            }
            Severity::Critical => {
                write!(f, "Critical")?;
            }
            Severity::Exhausted => {
                write!(f, "Exhausted")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Metric {
    pub resource: Resource,
    pub scope: Scope,
    pub severity: Severity,
}

pub enum ResourceEvent {
    CollectMetric(Metric),
    DispatchUsages(Usages),
    UpdateConfig(Config),
    Tick,
    Stop,
}

impl Display for ResourceEvent {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            ResourceEvent::CollectMetric { .. } => {
                write!(f, "CollectMetric")?;
            }
            ResourceEvent::DispatchUsages { .. } => {
                write!(f, "DispatchUsages")?;
            }
            ResourceEvent::UpdateConfig(_) => {
                write!(f, "UpdateConfig")?;
            }
            ResourceEvent::Tick => {
                write!(f, "Tick")?;
            }
            ResourceEvent::Stop => {
                write!(f, "Stop")?;
            }
        }
        Ok(())
    }
}
