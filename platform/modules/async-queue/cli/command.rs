pub fn check_available(available: bool) -> Result<(), &'static str> {
    if available {
        Ok(())
    } else {
        Err("Asynchronous invocation is not supported by this control-plane build")
    }
}

pub async fn run<Input, Reply, Error>(
    available: bool,
    read: impl FnOnce() -> Result<Input, Error>,
    enqueue: impl AsyncFnOnce(Input) -> Result<Reply, Error>,
    unavailable: impl FnOnce(&'static str) -> Error,
) -> Result<Reply, Error> {
    check_available(available).map_err(unavailable)?;
    enqueue(read()?).await
}
