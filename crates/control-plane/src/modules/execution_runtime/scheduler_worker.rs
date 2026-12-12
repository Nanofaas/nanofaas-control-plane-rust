//! Bind the shared worker to the control plane dispatch engine.
pub(crate) use nanofaas_scheduler::worker::WorkerError;
pub(crate) type SchedulerWorker<T> =
    nanofaas_scheduler::worker::SchedulerWorker<crate::scheduler_engine::SchedulerEngine<T>>;
