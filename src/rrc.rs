use tokio::sync::{
    mpsc::{self, error::TryRecvError},
    oneshot,
};

pub struct ResponseSender<R> {
    response_tx: oneshot::Sender<R>,
}

impl<R> ResponseSender<R> {
    fn new(response_tx: oneshot::Sender<R>) -> Self {
        Self { response_tx }
    }

    pub fn send(self, payload: R) -> Result<(), R> {
        self.response_tx.send(payload)
    }
}

pub struct ResponseReceiver<R> {
    response_rx: oneshot::Receiver<R>,
}

impl<R> ResponseReceiver<R> {
    fn new(response_rx: oneshot::Receiver<R>) -> Self {
        Self { response_rx }
    }

    pub async fn recv(self) -> Result<R, oneshot::error::RecvError> {
        self.response_rx.await
    }
}

pub fn initialize<T, R>(buffer_size: usize) -> (Server<T, R>, Client<T, R>) {
    let (tx, rx) = mpsc::channel(buffer_size);
    (Server::new(rx), Client::new(tx))
}

pub struct Server<T, R> {
    core_rx: mpsc::Receiver<(T, ResponseSender<R>)>,
}

impl<T, R> Server<T, R> {
    fn new(core_rx: mpsc::Receiver<(T, ResponseSender<R>)>) -> Self {
        Self { core_rx }
    }

    pub async fn recv(&mut self) -> Option<(T, ResponseSender<R>)> {
        self.core_rx.recv().await
    }

    pub fn try_recv(&mut self) -> Result<(T, ResponseSender<R>), TryRecvError> {
        self.core_rx.try_recv()
    }
}

#[derive(Clone)]
pub struct Client<T, R> {
    core_tx: mpsc::Sender<(T, ResponseSender<R>)>,
}

impl<T, R> Client<T, R> {
    fn new(core_tx: mpsc::Sender<(T, ResponseSender<R>)>) -> Self {
        Self { core_tx }
    }

    pub async fn send(
        &mut self,
        payload: T,
    ) -> Result<ResponseReceiver<R>, mpsc::error::SendError<T>> {
        let (tx, rx) = oneshot::channel();
        self.core_tx
            .send((payload, ResponseSender::new(tx)))
            .await
            .map_err(|e| mpsc::error::SendError(e.0 .0))?;
        Ok(ResponseReceiver::new(rx))
    }
}
