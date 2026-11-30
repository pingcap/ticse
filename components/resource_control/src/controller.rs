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

use std::{sync::Arc, thread, time::Instant};

use tikv_util::{info, mpsc};

use crate::{
    Config, EventHub, EventPublisher, MAX_BATCH_SIZE, ReadLimiter, ResourceCollector,
    ResourceEvent, ResourceHub, ResourcePublisher, ResourceSubscriber, ResourceType, ResourceUsage,
    TotalCpuMonitor, TransferLeaderLimiter,
};

#[derive(Clone)]
pub struct ResourceController {
    pub(crate) publisher: Arc<dyn ResourcePublisher>,
    pub(crate) event_hub: EventHub,
    pub(crate) read_limiter: Option<ReadLimiter>,
    pub(crate) transfer_leader_limiter: Option<TransferLeaderLimiter>,
    pub(crate) total_cpu_monitor: Arc<TotalCpuMonitor>,
    pub(crate) dir: String,
    pub(crate) for_test: bool,
}

impl ResourceController {
    pub fn new(config: Config) -> Self {
        let usage = ResourceUsage::new(config.clone());
        let event_hub = EventHub::new(config, usage);
        let (sender, receiver) = mpsc::unbounded();
        let publisher = Arc::new(EventPublisher::new(sender));
        let event_hub_clone_1 = event_hub.clone();
        std::thread::spawn(move || {
            ResourceController::recv_events(event_hub_clone_1, receiver);
        });
        Self {
            publisher,
            event_hub,
            read_limiter: None,
            transfer_leader_limiter: None,
            total_cpu_monitor: Arc::new(TotalCpuMonitor::default()),
            dir: String::new(),
            for_test: false,
        }
    }

    pub fn get_enabled(&self) -> bool {
        self.event_hub.get_enabled()
    }

    pub fn get_dry_run(&self) -> bool {
        self.event_hub.get_dry_run()
    }

    pub fn get_debug(&self) -> bool {
        self.event_hub.get_debug()
    }

    pub fn set_read_limiter(&mut self, read_limiter: ReadLimiter) {
        self.read_limiter = Some(read_limiter)
    }

    pub fn get_read_limiter(&mut self) -> Option<ReadLimiter> {
        self.read_limiter.clone()
    }

    pub fn set_transfer_leader_limiter(&mut self, transfer_leader_limiter: TransferLeaderLimiter) {
        self.transfer_leader_limiter = Some(transfer_leader_limiter)
    }

    pub fn get_transfer_leader_limiter(&mut self) -> Option<TransferLeaderLimiter> {
        self.transfer_leader_limiter.clone()
    }

    pub fn total_cpu_monitor(&self) -> Arc<TotalCpuMonitor> {
        self.total_cpu_monitor.clone()
    }

    pub fn register_subscriber(
        &self,
        resource_type: ResourceType,
        subscriber: Box<dyn ResourceSubscriber>,
    ) {
        self.event_hub
            .register_subscriber(resource_type, subscriber);
    }

    pub fn publisher(&self) -> Arc<dyn ResourcePublisher> {
        self.publisher.clone()
    }

    pub fn stop(&self) {
        self.publisher.publish(ResourceEvent::Stop);
    }

    pub fn run(&self) {
        info!("resource control run");
        let controller = self.clone();
        let mut collector = ResourceCollector::new(self.dir.clone());
        collector.for_test(self.for_test);
        self.total_cpu_monitor
            .set_pressure_interval(self.event_hub.get_stats_interval());
        std::thread::spawn(move || {
            let mut last_started = Instant::now();
            loop {
                let interval = controller.event_hub.get_stats_interval();
                // Space collection starts by the interval, including the work
                // done in the previous round.
                thread::sleep(interval.saturating_sub(last_started.elapsed()));
                if controller.event_hub.get_stopped() {
                    break;
                }
                last_started = Instant::now();
                if let Some(cpu_events) = collector.collect_cpu_events() {
                    for cpu_event in cpu_events {
                        controller.publisher.publish(cpu_event);
                    }
                }
                if let Some(disk_event) = collector.collect_disk_events() {
                    controller.publisher.publish(disk_event);
                }
                controller.publisher.publish(ResourceEvent::Tick);
            }
        });
    }

    fn recv_events(event_hub: EventHub, receiver: mpsc::Receiver<ResourceEvent>) {
        info!("resource control recv events");
        let mut events = Vec::new();
        while let Ok(event) = receiver.recv() {
            events.push(event);
            while let Ok(event) = receiver.try_recv() {
                events.push(event);
                if events.len() > MAX_BATCH_SIZE {
                    break;
                }
            }
            let stop = event_hub.on_events(&events);
            if stop {
                return;
            }
            events.clear();
        }
    }
}
