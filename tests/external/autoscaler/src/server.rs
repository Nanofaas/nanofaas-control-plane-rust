use nanofaas_core_api::scheduling::StrategyKind;

/// Simulate a target that picks one replica for no pending work and caps at three.
pub fn scale(_function: &str, pending: usize) -> usize {
    pending.clamp(1, 3)
}

pub fn supports(strategy: StrategyKind) -> bool {
    strategy == StrategyKind::External("redis-queue")
}

/// Record the action in the process log so the external HTTP fixture can observe it.
pub fn apply(function: &str, replicas: usize) {
    eprintln!("NANOFAAS_EXTERNAL_SCALE function={function} replicas={replicas}");
}
