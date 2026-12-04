#[cfg(test)]
mod tests {
    use crate::kubernetes_client::Client;

    #[test]
    fn makes_client() {
        let _ = Client;
    }
}
