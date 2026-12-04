macro_rules! make_client {
    () => {
        use crate::kubernetes_client::Client;
    };
}

pub fn invoke() {
    make_client!();
}
